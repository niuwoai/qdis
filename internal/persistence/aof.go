package persistence

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math/big"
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
//   - seqMu 是顺序屏障。控制面变更及 rewrite 的边界窗口取写锁，数据命令取
//     读锁，保证 tenant_create 一定排在该租户的数据命令之前。
//   - writeMu 保护组提交缓冲、文件写入、持久化故障与复制位点。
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

	writeMu sync.Mutex
	file    *os.File
	ticker  *time.Ticker
	stopCh  chan struct{}
	workers sync.WaitGroup

	// 每次打开都随机选择一个正世代号，防止重启后旧复制位点恰好匹配新文件。
	// Rewrite 递增世代号。从节点带 (epoch, offset) 续传，epoch 不符即全量重同步。
	// written 是文件已写入字节数，即复制位点。notify 在每次追加后关闭重建，
	// 供复制流 tail 等待新数据。三者由 writeMu 保护。
	epoch   int64
	written int64
	notify  chan struct{}

	// everysec/no 组提交，后台微批写入后才推进 written 并唤醒复制流。
	// always 只复用编码缓冲，每条同步写入并 Sync 成功后再推进位点。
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
	rewriteAttempt      time.Time
	rewriteFailed       time.Time
	rewriteCooldownFrom time.Time
	rewriteFailures     uint64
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
	MaxmemoryPolicy  string   `json:"maxmemory_policy,omitempty"`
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
	st := a.RewriteStatus()
	return st.Threshold, st.Running, st.Succeeded, st.Bytes
}

type RewriteStats struct {
	Threshold, Bytes, Pending    int64
	Running                      bool
	Attempted, Succeeded, Failed time.Time
	Duration                     time.Duration
	Failures                     uint64
}

func (a *AOF) RewriteStatus() RewriteStats {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	pending := int64(len(a.pending))
	return RewriteStats{Threshold: a.autoRewriteBytes, Bytes: a.written + pending, Pending: pending, Running: a.rewriteRunning.Load(), Attempted: a.rewriteAttempt, Succeeded: a.lastRewriteAt, Failed: a.rewriteFailed, Duration: a.lastRewriteDuration, Failures: a.rewriteFailures}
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
	if !a.rewriteCooldownFrom.IsZero() && time.Since(a.rewriteCooldownFrom) < a.autoRewriteCooldown() {
		return
	}
	if a.rewriteRunning.Load() {
		return // 已有一次在跑；真正的互斥由 Rewrite 内部的 CAS 保证
	}
	// 失败也需要退避；否则磁盘已经追不上写入时，每次 flush 都会立刻再启动
	// 一轮昂贵折叠，形成 rewrite 风暴。成功提交会把时间更新为完成时刻。
	a.rewriteCooldownFrom = time.Now()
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

var errAOFNotOpen = errors.New("aof is not open")

// HealthError 供写入入口和就绪检查读取。首次落盘错误在关闭后仍然保留。
func (a *AOF) HealthError() error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.healthErrorLocked()
}

func (a *AOF) healthErrorLocked() error {
	if a.flushErr != nil {
		return a.flushErr
	}
	if a.file == nil {
		return errAOFNotOpen
	}
	return nil
}

// failLocked 只记首次错误，唤醒复制等待者；调用方持有 writeMu。
func (a *AOF) failLocked(err error) error {
	if a.flushErr == nil {
		a.flushErr = err
		close(a.notify)
		a.notify = make(chan struct{})
		logger.Error("AOF persistence failed, further writes disabled", "error", err, "path", a.path)
	}
	return a.flushErr
}

func (a *AOF) Open() error {
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.flushErr != nil || a.file != nil {
		return a.flushErr
	}
	if err := os.MkdirAll(filepath.Dir(a.path), 0755); err != nil {
		return fmt.Errorf("create AOF directory: %w", err)
	}
	// 为后续 rewrite 自增预留足够的正数空间。
	const epochRange = 1 << 62
	epoch, err := rand.Int(rand.Reader, big.NewInt(epochRange))
	if err != nil {
		return fmt.Errorf("generate AOF epoch: %w", err)
	}
	f, size, err := openAOFForAppend(a.path)
	if err != nil {
		return fmt.Errorf("open AOF for append: %w", err)
	}
	a.file, a.written = f, size
	a.epoch = epoch.Int64() + 1
	a.stopCh = make(chan struct{})
	if a.fsync == AOFSyncEverySec {
		ticker := time.NewTicker(time.Second)
		a.ticker = ticker
		a.workers.Go(func() { a.syncLoop(ticker) })
	}
	if a.fsync != AOFSyncAlways {
		a.workers.Go(a.flushLoop)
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
			return // 最后一批由 Close 同步刷出并检查错误。
		}
		// 攒批窗口：吞吐高时一批数百条；带来的最大额外延迟远小于
		// everysec 的持久化窗口，也小于复制的网络往返
		time.Sleep(200 * time.Microsecond)
		if err := a.flush(); err != nil {
			return // 首次错误已由 failLocked 报警并禁止后续追加。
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
	if a.flushErr != nil || a.file == nil || len(a.pending) == 0 {
		return a.flushErr
	}
	n, err := a.file.Write(a.pending)
	if err == nil && n != len(a.pending) {
		err = io.ErrShortWrite
	}
	if err != nil {
		// 部分写入不能重试整批，也不能把半条记录发布为复制位点。
		a.pending = nil
		return a.failLocked(fmt.Errorf("write AOF batch: %w", err))
	}
	if cap(a.pending) > 1<<20 {
		a.pending = nil // 突发大批之后不长期占着缓冲
	} else {
		a.pending = a.pending[:0]
	}
	if a.fsync == AOFSyncAlways {
		if err := a.syncLocked(); err != nil {
			return err
		}
	}
	a.written += int64(n)
	close(a.notify)
	a.notify = make(chan struct{})
	select {
	case <-a.stopCh:
		// 关闭期间不再触发新的重写。
	default:
		a.maybeAutoRewrite()
	}
	return nil
}

func (a *AOF) Close() error {
	// 后台 rewrite 在大文件上可能运行较久；必须等它完成再摘掉 file，
	// 否则它会在最终切换阶段撞上 "aof is not open" 并留下暂存文件。
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()
	a.writeMu.Lock()
	if a.file == nil {
		err := a.flushErr
		a.writeMu.Unlock()
		return err
	}
	if a.ticker != nil {
		a.ticker.Stop()
		a.ticker = nil
	}
	close(a.stopCh)
	// 即使刷出失败也要尝试同步已写部分、关闭句柄，并把所有错误返回给调用方。
	err := a.flushLocked()
	if syncErr := a.file.Sync(); syncErr != nil {
		err = errors.Join(err, fmt.Errorf("sync AOF on close: %w", syncErr))
	}
	if closeErr := a.file.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close AOF: %w", closeErr))
	}
	if err != nil {
		a.failLocked(err)
	}
	a.file = nil
	a.writeMu.Unlock()
	a.workers.Wait()
	return err
}

func (a *AOF) syncLoop(ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
			if err := a.Sync(); err != nil {
				return // failLocked 已记录故障，直到重启都不再接受新写入。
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
	if err := a.healthErrorLocked(); err != nil {
		return err
	}
	if err := a.file.Sync(); err != nil {
		return a.failLocked(fmt.Errorf("sync AOF: %w", err))
	}
	return nil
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
	return a.AppendRedisAt(instanceID, db, command, args, time.Now().UnixNano())
}

// AppendRedisAt 保留实际执行时间。事务内的单次写也不能用 EXEC 结束时间替代。
func (a *AOF) AppendRedisAt(instanceID string, db int, command string, args []string, atUnixNano int64) error {
	return a.appendEntry(AOFEntry{Type: "redis", AtUnixNano: atUnixNano, InstanceID: instanceID, DB: db, Command: strings.ToUpper(command), Args: args})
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
	return a.AppendTenantCreateWithPolicyLocked(instanceID, password, memoryLimit, qpsLimit, tpsLimit, mode, redis.EvictNone)
}

// AppendTenantCreateWithPolicyLocked 记录创建时生效的存储模式和淘汰策略。
func (a *AOF) AppendTenantCreateWithPolicyLocked(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int, mode redis.StorageMode, policy redis.EvictionPolicy) error {
	return a.appendLocked(AOFEntry{
		Type: "tenant_create", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, Password: password,
		MemoryLimitBytes: memoryLimit, QPSLimit: qpsLimit, TPSLimit: tpsLimit,
		StorageMode: string(mode), MaxmemoryPolicy: policy.String(),
	})
}

func (a *AOF) AppendTenantUpdate(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string) error {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	return a.AppendTenantUpdateLocked(instanceID, memoryLimit, qpsLimit, tpsLimit, password)
}

func (a *AOF) AppendTenantUpdateLocked(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string) error {
	return a.AppendTenantUpdateWithPolicyLocked(instanceID, memoryLimit, qpsLimit, tpsLimit, password, nil)
}

// AppendTenantUpdateWithPolicyLocked 用 nil 表示未修改策略，显式重置会写入 noeviction。
func (a *AOF) AppendTenantUpdateWithPolicyLocked(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string, policy *redis.EvictionPolicy) error {
	entry := AOFEntry{Type: "tenant_update", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID}
	if policy != nil {
		entry.MaxmemoryPolicy = policy.String()
	}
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

// always 在写入并同步成功后确认；everysec/no 在健康的组提交缓冲接收后确认，
// 后台写入或同步一旦失败，后续请求通过同一把锁看到首次错误。
func (a *AOF) appendEntry(entry AOFEntry) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if err := a.healthErrorLocked(); err != nil {
		return err
	}
	a.pending = appendEntryLine(a.pending, &entry)
	if a.fsync == AOFSyncAlways {
		return a.flushLocked()
	}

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
	if err := a.flushLocked(); err != nil {
		return 0, a.written // 故障时不发布可续传的正世代号。
	}
	return a.epoch, a.written
}

// WaitForData 阻塞到位点推进越过 offset、世代变更或 done 关闭。
// 故障或关闭时以无效世代 0 通知调用方终止复制流。
func (a *AOF) WaitForData(epoch, offset int64, done <-chan struct{}) (int64, int64) {
	for {
		a.writeMu.Lock()
		e, w, ch, stop := a.epoch, a.written, a.notify, a.stopCh
		unavailable := a.healthErrorLocked() != nil
		a.writeMu.Unlock()
		if unavailable {
			return 0, w
		}
		if e != epoch || w > offset {
			return e, w
		}
		select {
		case <-ch:
		case <-done:
			return e, w
		case <-stop:
			return 0, w
		}
	}
}

// Path 返回 AOF 文件路径（复制流直接读文件）。
func (a *AOF) Path() string { return a.path }

// ApplyEntry 应用一条复制/重放条目（从节点拉流用，与本地重放同一套语义）。
func ApplyEntry(manager *redis.TenantManager, entry AOFEntry) error {
	// 外部增量入口只接受业务记录。合法首行由 ReplicaPair 或折叠前缀读取器消费。
	if entry.Type == aofBaseType {
		return errors.New("unexpected AOF generation record in incremental stream")
	}
	return applyEntry(manager, entry)
}

func (a *AOF) Replay() error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file != nil {
		return errors.New("cannot replay an open AOF")
	}
	f, err := os.Open(a.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open AOF for replay: %w", err)
	}
	return errors.Join(readAOFRecords(f, a.replayEntry), f.Close())
}

func (a *AOF) replayEntry(entry AOFEntry) error {
	return applyEntry(a.manager, entry)
}

func applyEntry(manager *redis.TenantManager, entry AOFEntry) error {
	switch entry.Type {
	case aofBaseType:
		// 本地恢复先由 LoadForAOF 校验文件配对，readAOFRecords 再校验首行位置和长度。
		return nil
	case "tenant_create":
		mode := redis.StorageModeMemory
		if entry.StorageMode != "" {
			parsed, ok := redis.ParseStorageMode(entry.StorageMode)
			if !ok {
				return fmt.Errorf("invalid storage mode %q", entry.StorageMode)
			}
			mode = parsed
		}
		policy, ok := redis.ParseEvictionPolicy(entry.MaxmemoryPolicy)
		if !ok {
			return errors.New("invalid tenant_create maxmemory_policy")
		}
		err := manager.CreateTenantWithStorageMode(entry.InstanceID, entry.Password, entry.MemoryLimitBytes, entry.QPSLimit, entry.TPSLimit, mode)
		if errors.Is(err, redis.ErrTenantExists) {
			return nil
		}
		if err != nil {
			return err
		}
		tenant, err := manager.GetTenant(entry.InstanceID)
		if err != nil {
			return err
		}
		tenant.SetEvictionPolicy(policy)
		return nil
	case "tenant_update":
		var patch redis.TenantPatch
		if entry.MaxmemoryPolicy != "" {
			policy, ok := redis.ParseEvictionPolicy(entry.MaxmemoryPolicy)
			if !ok {
				return errors.New("invalid tenant_update maxmemory_policy")
			}
			patch.Policy = &policy
		}
		if entry.MemoryLimitBytes != 0 {
			patch.Memory = &entry.MemoryLimitBytes
		}
		if entry.QPSLimit != 0 {
			patch.QPS = &entry.QPSLimit
		}
		if entry.TPSLimit != 0 {
			patch.TPS = &entry.TPSLimit
		}
		if entry.Password != "" {
			patch.Password = &entry.Password
		}
		_, _, err := manager.PatchTenant(entry.InstanceID, patch, nil)
		return err
	case "tenant_delete":
		err := manager.DeleteTenant(entry.InstanceID)
		if err == redis.ErrTenantNotFound {
			return nil
		}
		return err
	case "redis":
		return redis.ReplayCommandAt(manager, entry.InstanceID, entry.DB, entry.Command, entry.Args, entry.AtUnixNano)
	default:
		return fmt.Errorf("unknown aof entry type %q", entry.Type)
	}
}

func cloneStrings(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}
