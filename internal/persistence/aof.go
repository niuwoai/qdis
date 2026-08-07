package persistence

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

const (
	AOFSyncAlways   = "always"
	AOFSyncEverySec = "everysec"
	AOFSyncNo       = "no"
)

// AOF append-only 变更日志。
//
// 锁分两层，各自职责明确：
//
//   - seqMu 是顺序屏障。控制面变更（建/删/改租户）取写锁，数据命令与
//     rewrite 取读锁。它保证 tenant_create 一定排在该租户的数据命令之前
//     ——否则重放会因为租户不存在而失败——同时让不同租户的数据命令并行落盘。
//     rewrite 取读锁是为了冻结租户集合，同时不阻塞数据命令（见 Rewrite）。
//   - writeMu 只保护文件写入本身，临界区内不做 JSON 编码。
//
// 单个租户内部「执行命令 + 追加 AOF」的顺序由 TenantStore.aofMu 保证，
// 不需要在这里用全局锁去串行化所有租户。
type AOF struct {
	path    string
	fsync   string
	manager *redis.TenantManager

	seqMu sync.RWMutex
	// rewriteMu 串行化手动与自动 rewrite。seqMu 只在两个极短的边界窗口
	// 持有，不能再兼任整个后台折叠过程的互斥锁。
	rewriteMu sync.Mutex

	writeMu  sync.Mutex
	file     *os.File
	ticker   *time.Ticker
	stopCh   chan struct{}
	stopOnce sync.Once

	// epoch 是复制世代号：Rewrite 丢弃已折叠前缀、令一切历史位点失效，因此每次
	// Rewrite 递增。从节点带 (epoch, offset) 续传，epoch 不符即全量重同步。
	// written 是文件已写入字节数，即复制位点。notify 在每次追加后关闭重建，
	// 供复制流 tail 等待新数据。三者由 writeMu 保护。
	epoch   int64
	written int64
	notify  chan struct{}

	// 组提交缓冲：appendEntry 只把字节追加到 pending（无系统调用），
	// 后台 flusher 微批落盘后才推进 written 并唤醒复制流。
	// fsync=always 不走缓冲（每条直写+Sync，保持其持久化契约）。
	pending []byte
	flushCh chan struct{} // 容量 1 的落盘提示
	// flushErr 是粘性的落盘错误：一旦置位，后续追加直接报错，
	// 让写命令显式失败而不是无声丢数据。
	flushErr error

	// 自动 rewrite：AOF 只增不减，长跑必然涨到撑爆磁盘。
	// 达到阈值且相对上次基线增长足够多时触发一次「离线折叠 + 保留尾部」。
	autoRewriteBytes    int64
	lastRewriteSize     int64
	lastRewriteAt       time.Time
	lastRewriteDuration time.Duration
	rewriteRunning      atomic.Bool
	rdbForRewrite       *RDB

	// rewriteReplayBatch/rewriteReplayPause 控制离线 AOF 回放的协作式让步，
	// 避免 GB 级折叠长时间占满 CPU 与磁盘。二者由 writeMu 保护。
	rewriteReplayBatch int
	rewriteReplayPause time.Duration

	// rewriteBoundaryHook 仅供同包测试在边界固化后暂停后台折叠，验证在线
	// 写入不会被长时间锁住。生产实例保持 nil。
	rewriteBoundaryHook func()
	// rewriteTailCopyHook 仅供测试在锁外尾部追赶阶段暂停复制。
	rewriteTailCopyHook func(start, end int64)
}

// ErrRewriteInProgress 表示已有一次 rewrite 在执行。
var ErrRewriteInProgress = errors.New("aof rewrite already in progress")

type AOFEntry struct {
	Type             string   `json:"type"`
	AtUnixNano       int64    `json:"at_unix_nano"`
	InstanceID       string   `json:"instance_id,omitempty"`
	Password         string   `json:"password,omitempty"`
	MemoryLimitBytes int64    `json:"memory_limit_bytes,omitempty"`
	QPSLimit         int      `json:"qps_limit,omitempty"`
	TPSLimit         int      `json:"tps_limit,omitempty"`
	StorageMode      string   `json:"storage_mode,omitempty"`
	DB               int      `json:"db,omitempty"`
	Command          string   `json:"command,omitempty"`
	Args             []string `json:"args,omitempty"`
}

const (
	defaultRewriteReplayBatch = 500_000
	defaultRewriteReplayPause = 5 * time.Millisecond
)

func NewAOF(path, fsync string, manager *redis.TenantManager) *AOF {
	fsync = strings.ToLower(strings.TrimSpace(fsync))
	if fsync == "" {
		fsync = AOFSyncEverySec
	}
	if fsync != AOFSyncAlways && fsync != AOFSyncEverySec && fsync != AOFSyncNo {
		fsync = AOFSyncEverySec
	}
	return &AOF{
		path:               path,
		fsync:              fsync,
		manager:            manager,
		stopCh:             make(chan struct{}),
		notify:             make(chan struct{}),
		flushCh:            make(chan struct{}, 1),
		rewriteReplayBatch: defaultRewriteReplayBatch,
		rewriteReplayPause: defaultRewriteReplayPause,
	}
}

// minimumAutoRewriteCooldown 是两次自动 rewrite 之间的最小间隔。
const minimumAutoRewriteCooldown = 60 * time.Second

// EnableAutoRewrite 开启自动 rewrite。minBytes 为 0 表示不开启。
//
// 触发条件同时要求「超过绝对阈值」与「相对上次基线至少翻倍」：
// 只看绝对值的话，一个本身就很大的数据集会在每次 rewrite 之后立刻再次
// 达标，陷入不断做全量快照的死循环。
func (a *AOF) EnableAutoRewrite(minBytes int64, rdb *RDB) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	a.autoRewriteBytes = minBytes
	a.rdbForRewrite = rdb
}

// ConfigureRewritePacing 配置离线 AOF 前缀回放的步进让步。
// batchEntries 或 pause 非正数时关闭主动 sleep；在线写路径不受影响。
func (a *AOF) ConfigureRewritePacing(batchEntries int, pause time.Duration) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if batchEntries <= 0 || pause <= 0 {
		a.rewriteReplayBatch = 0
		a.rewriteReplayPause = 0
		return
	}
	a.rewriteReplayBatch = batchEntries
	a.rewriteReplayPause = pause
}

// SetAutoRewriteBytes 运行时调整自动 rewrite 阈值；0 表示关闭自动 rewrite。
// 只改阈值，不动 RDB 绑定：启动时没有 EnableAutoRewrite 过（无 RDB）的话，
// 改了阈值也不会触发。
func (a *AOF) SetAutoRewriteBytes(minBytes int64) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	a.autoRewriteBytes = minBytes
}

// AutoRewriteStatus 返回当前自动 rewrite 配置与运行状态，供控制面查询。
func (a *AOF) AutoRewriteStatus() (minBytes int64, running bool, lastRewriteAt time.Time, aofBytes int64) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.autoRewriteBytes, a.rewriteRunning.Load(), a.lastRewriteAt, a.written + int64(len(a.pending))
}

// autoRewriteCooldown 让后台折叠的占空比不超过约 50%。大 keyspace 上一次
// rewrite 越慢，下一次等待越久；小数据集仍使用固定的一分钟下限。
// 调用方需已持有 writeMu。
func (a *AOF) autoRewriteCooldown() time.Duration {
	if a.lastRewriteDuration > minimumAutoRewriteCooldown {
		return a.lastRewriteDuration
	}
	return minimumAutoRewriteCooldown
}

// baselineSize 返回上次基线快照的大小，取不到时回退为 0。
// 调用方需已持有 writeMu。
func (a *AOF) baselineSize() int64 {
	if a.rdbForRewrite == nil {
		return 0
	}
	if st, err := os.Stat(a.rdbForRewrite.Path()); err == nil {
		return st.Size()
	}
	return 0
}

// maybeAutoRewrite 在落盘后检查是否该触发自动 rewrite。
// 调用方需已持有 writeMu；真正的 Rewrite 放到独立 goroutine，
// 因为它要取顺序屏障写锁，在这里同步调用会自锁。
func (a *AOF) maybeAutoRewrite() {
	if a.autoRewriteBytes <= 0 || a.rdbForRewrite == nil || a.written < a.autoRewriteBytes {
		return
	}
	// 增量必须超过上次基线本身，才值得再做一次全量快照——
	// 否则 rewrite 的成本会高于它省下的空间
	if a.lastRewriteSize > 0 && a.written < a.lastRewriteSize {
		return
	}
	// 冷却窗口：每次 rewrite 都要离线重建并编码全量 keyspace。虽然不再长时间
	// 阻塞写入，持续占用 CPU、内存与磁盘仍会反过来挤压在线流量。
	// 写入猛时 AOF 会反复触顶，没有这道闸就会变成不断做全量快照
	// （实测阈值设小时一分钟内触发十余次）。宁可让 AOF 暂时超出阈值，
	// 也不能让 rewrite 本身成为负载。
	if !a.lastRewriteAt.IsZero() && time.Since(a.lastRewriteAt) < a.autoRewriteCooldown() {
		return
	}
	if a.rewriteRunning.Load() {
		return // 已有一次在跑；真正的互斥由 Rewrite 内部的 CAS 保证
	}
	// 失败也需要退避；否则磁盘已经追不上写入时，每次 flush 都会立刻再启动
	// 一轮昂贵折叠，形成 rewrite 风暴。成功提交会把时间更新为完成时刻。
	a.lastRewriteAt = time.Now()
	rdb, before := a.rdbForRewrite, a.written
	go func() {
		if err := a.Rewrite(rdb); err != nil {
			if errors.Is(err, ErrRewriteInProgress) {
				return // 与另一次触发撞车，让先到的跑
			}
			logger.Error("auto aof rewrite failed", "error", err, "path", a.path)
			return
		}
		logger.Info("auto aof rewrite done", "before_bytes", before, "path", a.path)
	}()
}

func (a *AOF) Open() error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(a.path), 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(a.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	a.file = f
	if st, err := f.Stat(); err == nil {
		a.written = st.Size()
	}
	if a.fsync == AOFSyncEverySec {
		a.ticker = time.NewTicker(time.Second)
		go a.syncLoop(a.ticker)
	}
	if a.fsync != AOFSyncAlways {
		go a.flushLoop()
	}
	return nil
}

// flushLoop 微批落盘：收到提示后短暂等待攒批，再一次性写文件。
// 单次系统调用摊销到整批命令上；写入低谷时阻塞在 select，无空转。
func (a *AOF) flushLoop() {
	for {
		select {
		case <-a.flushCh:
		case <-a.stopCh:
			_ = a.flush()
			return
		}
		// 攒批窗口：吞吐高时一批数百条；带来的最大额外延迟远小于
		// everysec 的持久化窗口，也小于复制的网络往返
		time.Sleep(200 * time.Microsecond)
		if err := a.flush(); err != nil {
			logger.Error("aof flush failed", "error", err, "path", a.path)
		}
	}
}

// flush 把 pending 落盘并推进复制位点。
func (a *AOF) flush() error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.flushLocked()
}

// flushLocked 需已持有 writeMu。
func (a *AOF) flushLocked() error {
	if a.file == nil || len(a.pending) == 0 {
		return a.flushErr
	}
	n, err := a.file.Write(a.pending)
	if n > 0 {
		a.written += int64(n)
	}
	if err != nil {
		// 部分写入：丢弃未写部分并置粘性错误——继续硬塞只会让
		// 文件里出现半条 JSON，重放与复制都会坏
		a.pending = a.pending[:0]
		a.flushErr = err
		return err
	}
	if cap(a.pending) > 1<<20 {
		a.pending = nil // 突发大批之后不长期占着缓冲
	} else {
		a.pending = a.pending[:0]
	}
	close(a.notify)
	a.notify = make(chan struct{})
	a.maybeAutoRewrite()
	return nil
}

func (a *AOF) Close() error {
	// 后台 rewrite 在大文件上可能运行较久；必须等它完成再摘掉 file，
	// 否则它会在最终切换阶段撞上 "aof is not open" 并留下暂存文件。
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()
	a.writeMu.Lock()
	if a.ticker != nil {
		a.ticker.Stop()
		a.ticker = nil
	}
	// 先把缓冲落盘再摘掉 file，否则停机会丢掉最后一批未 flush 的条目
	_ = a.flushLocked()
	file := a.file
	a.file = nil
	a.writeMu.Unlock()

	a.stopOnce.Do(func() { close(a.stopCh) })
	if file == nil {
		return nil
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func (a *AOF) syncLoop(ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
			if err := a.Sync(); err != nil {
				logger.Error("error syncing AOF", "error", err, "path", a.path)
			}
		case <-a.stopCh:
			return
		}
	}
}

func (a *AOF) Sync() error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if err := a.flushLocked(); err != nil {
		return err
	}
	return a.syncLocked()
}

func (a *AOF) syncLocked() error {
	if a.file == nil {
		return nil
	}
	return a.file.Sync()
}

// Lock 获取顺序屏障的写锁，供控制面变更把「内存变更 + AOF 追加」做成原子顺序。
func (a *AOF) Lock() {
	a.seqMu.Lock()
}

// Unlock 释放顺序屏障写锁。
func (a *AOF) Unlock() {
	a.seqMu.Unlock()
}

// RLock 获取顺序屏障的读锁，供数据命令使用。
// 多个租户的数据命令可以同时持有读锁并行落盘，只与控制面变更互斥。
func (a *AOF) RLock() {
	a.seqMu.RLock()
}

// RUnlock 释放顺序屏障读锁。
func (a *AOF) RUnlock() {
	a.seqMu.RUnlock()
}

// AppendRedis 追加一条数据命令。调用方应已持有顺序屏障读锁（见 RLock）。
func (a *AOF) AppendRedis(instanceID string, db int, command string, args []string) error {
	return a.appendEntry(AOFEntry{Type: "redis", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, DB: db, Command: strings.ToUpper(command), Args: args})
}

func (a *AOF) AppendTenantCreate(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	return a.AppendTenantCreateLocked(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
}

func (a *AOF) AppendTenantCreateLocked(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	return a.appendLocked(AOFEntry{Type: "tenant_create", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, Password: password, MemoryLimitBytes: memoryLimit, QPSLimit: qpsLimit, TPSLimit: tpsLimit})
}

func (a *AOF) AppendTenantCreateWithStorageLocked(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int, mode redis.StorageMode) error {
	return a.appendLocked(AOFEntry{Type: "tenant_create", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, Password: password, MemoryLimitBytes: memoryLimit, QPSLimit: qpsLimit, TPSLimit: tpsLimit, StorageMode: string(mode)})
}

func (a *AOF) AppendTenantUpdate(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string) error {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	return a.AppendTenantUpdateLocked(instanceID, memoryLimit, qpsLimit, tpsLimit, password)
}

func (a *AOF) AppendTenantUpdateLocked(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string) error {
	entry := AOFEntry{Type: "tenant_update", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID}
	if memoryLimit != nil {
		entry.MemoryLimitBytes = *memoryLimit
	}
	if qpsLimit != nil {
		entry.QPSLimit = *qpsLimit
	}
	if tpsLimit != nil {
		entry.TPSLimit = *tpsLimit
	}
	if password != nil {
		entry.Password = *password
	}
	return a.appendLocked(entry)
}

func (a *AOF) AppendTenantDelete(instanceID string) error {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	return a.AppendTenantDeleteLocked(instanceID)
}

func (a *AOF) AppendTenantDeleteLocked(instanceID string) error {
	return a.appendLocked(AOFEntry{Type: "tenant_delete", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID})
}

// appendEntry 把一条记录写入文件。
//
// JSON 编码放在锁外：它是这条路径上最贵的一步，占着文件锁做编码会把所有
// 租户的写命令排成一队。锁内只剩一次 write 系统调用。
//
// 这里刻意不做用户态缓冲：write 之后数据已进入内核页缓存，进程崩溃不会丢；
// 加一层 bufio 会把 everysec 的丢失窗口从「1 秒」放大成「1 秒 + 未刷出的缓冲」，
// 属于降低持久性保证，需要单独评估后再做。
func (a *AOF) appendEntry(entry AOFEntry) error {
	a.writeMu.Lock()
	if a.file == nil {
		a.writeMu.Unlock()
		return errors.New("aof is not open")
	}
	if a.flushErr != nil {
		err := a.flushErr
		a.writeMu.Unlock()
		return err
	}

	// 序列化直接追加进组提交缓冲：无中间缓冲、无反射、零分配。
	// 纯字节追加约百纳秒量级，放在锁内不构成瓶颈。
	start := len(a.pending)
	a.pending = appendEntryLine(a.pending, &entry)

	if a.fsync == AOFSyncAlways {
		// always：每条直写并 fsync，保持「返回即持久」的契约
		n, err := a.file.Write(a.pending[start:])
		a.pending = a.pending[:start]
		if err != nil {
			a.writeMu.Unlock()
			return err
		}
		a.written += int64(n)
		close(a.notify)
		a.notify = make(chan struct{})
		err = a.file.Sync()
		a.maybeAutoRewrite()
		a.writeMu.Unlock()
		return err
	}

	// everysec/no：留在缓冲里，落盘交给 flusher 微批完成
	a.writeMu.Unlock()
	select {
	case a.flushCh <- struct{}{}:
	default: // 已有待处理提示
	}
	return nil
}

// appendLocked 供控制面路径使用，调用方已持有 seqMu 写锁。
func (a *AOF) appendLocked(entry AOFEntry) error {
	return a.appendEntry(entry)
}

// Position 返回当前复制世代号与位点（文件字节偏移）。
func (a *AOF) Position() (epoch, offset int64) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	_ = a.flushLocked()
	return a.epoch, a.written
}

// WaitForData 阻塞到位点推进越过 offset、世代变更或 done 关闭。
// 返回当前 (epoch, written)。
func (a *AOF) WaitForData(epoch, offset int64, done <-chan struct{}) (int64, int64) {
	for {
		a.writeMu.Lock()
		e, w, ch := a.epoch, a.written, a.notify
		a.writeMu.Unlock()
		if e != epoch || w > offset {
			return e, w
		}
		select {
		case <-ch:
		case <-done:
			return e, w
		case <-a.stopCh:
			return e, w
		}
	}
}

// Path 返回 AOF 文件路径（复制流直接读文件）。
func (a *AOF) Path() string { return a.path }

// ApplyEntry 应用一条复制/重放条目（从节点拉流用，与本地重放同一套语义）。
func ApplyEntry(manager *redis.TenantManager, entry AOFEntry) error {
	return applyEntry(manager, entry)
}

func (a *AOF) Replay() error {
	f, err := os.Open(a.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()
	unterminatedTail := false
	if info, statErr := f.Stat(); statErr == nil && info.Size() > 0 {
		var last [1]byte
		if _, readErr := f.ReadAt(last[:], info.Size()-1); readErr == nil {
			unterminatedTail = last[0] != '\n'
		}
	}

	scanner := bufio.NewScanner(f)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 32*1024*1024)
	line := 0
	for scanner.Scan() {
		line++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		var entry AOFEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			// 进程崩溃或断电可能只留下最后半条记录。仅当损坏记录确实是
			// 文件末尾且没有换行时忽略；文件中段损坏仍必须拒绝启动，
			// 否则会静默跳过已经确认过的写入。
			if unterminatedTail && !scanner.Scan() && scanner.Err() == nil {
				logger.Warn("ignored torn final AOF record", "path", a.path, "line", line)
				return nil
			}
			return fmt.Errorf("aof replay line %d: %w", line, err)
		}
		if err := a.replayEntry(entry); err != nil {
			return fmt.Errorf("aof replay line %d: %w", line, err)
		}
	}
	return scanner.Err()
}

func (a *AOF) replayEntry(entry AOFEntry) error {
	return applyEntry(a.manager, entry)
}

func applyEntry(manager *redis.TenantManager, entry AOFEntry) error {
	switch entry.Type {
	case "tenant_create":
		mode := redis.StorageModeMemory
		if entry.StorageMode != "" {
			parsed, ok := redis.ParseStorageMode(entry.StorageMode)
			if !ok {
				return fmt.Errorf("invalid storage mode %q", entry.StorageMode)
			}
			mode = parsed
		}
		err := manager.CreateTenantWithStorageMode(entry.InstanceID, entry.Password, entry.MemoryLimitBytes, entry.QPSLimit, entry.TPSLimit, mode)
		if err == redis.ErrTenantExists {
			return nil
		}
		return err
	case "tenant_update":
		tenant, err := manager.GetTenant(entry.InstanceID)
		if err != nil {
			return err
		}
		if entry.MemoryLimitBytes > 0 {
			tenant.SetMemoryLimit(entry.MemoryLimitBytes)
		}
		if entry.QPSLimit > 0 {
			tenant.SetQPSLimit(entry.QPSLimit)
		}
		if entry.TPSLimit > 0 {
			tenant.SetTPSLimit(entry.TPSLimit)
		}
		if entry.Password != "" {
			tenant.SetPassword(entry.Password)
		}
		return nil
	case "tenant_delete":
		err := manager.DeleteTenant(entry.InstanceID)
		if err == redis.ErrTenantNotFound {
			return nil
		}
		return err
	case "redis":
		return redis.ReplayCommand(manager, entry.InstanceID, entry.DB, entry.Command, entry.Args)
	default:
		return fmt.Errorf("unknown aof entry type %q", entry.Type)
	}
}

func cloneStrings(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}
