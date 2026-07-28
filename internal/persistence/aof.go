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
//   - seqMu 是顺序屏障。控制面变更（建/删/改租户、rewrite）取写锁，
//     数据命令取读锁。它保证 tenant_create 一定排在该租户的数据命令之前
//     ——否则重放会因为租户不存在而失败——同时让不同租户的数据命令并行落盘。
//   - writeMu 只保护文件写入本身，临界区内不做 JSON 编码。
//
// 单个租户内部「执行命令 + 追加 AOF」的顺序由 TenantStore.aofMu 保证，
// 不需要在这里用全局锁去串行化所有租户。
type AOF struct {
	path    string
	fsync   string
	manager *redis.TenantManager

	seqMu sync.RWMutex

	writeMu  sync.Mutex
	file     *os.File
	ticker   *time.Ticker
	stopCh   chan struct{}
	stopOnce sync.Once
}

type AOFEntry struct {
	Type             string   `json:"type"`
	AtUnixNano       int64    `json:"at_unix_nano"`
	InstanceID       string   `json:"instance_id,omitempty"`
	Password         string   `json:"password,omitempty"`
	MemoryLimitBytes int64    `json:"memory_limit_bytes,omitempty"`
	QPSLimit         int      `json:"qps_limit,omitempty"`
	TPSLimit         int      `json:"tps_limit,omitempty"`
	DB               int      `json:"db,omitempty"`
	Command          string   `json:"command,omitempty"`
	Args             []string `json:"args,omitempty"`
}

func NewAOF(path, fsync string, manager *redis.TenantManager) *AOF {
	fsync = strings.ToLower(strings.TrimSpace(fsync))
	if fsync == "" {
		fsync = AOFSyncEverySec
	}
	if fsync != AOFSyncAlways && fsync != AOFSyncEverySec && fsync != AOFSyncNo {
		fsync = AOFSyncEverySec
	}
	return &AOF{path: path, fsync: fsync, manager: manager, stopCh: make(chan struct{})}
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
	if a.fsync == AOFSyncEverySec {
		a.ticker = time.NewTicker(time.Second)
		go a.syncLoop(a.ticker)
	}
	return nil
}

func (a *AOF) Close() error {
	a.writeMu.Lock()
	if a.ticker != nil {
		a.ticker.Stop()
		a.ticker = nil
	}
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
	return a.appendEntry(AOFEntry{Type: "redis", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, DB: db, Command: strings.ToUpper(command), Args: cloneStrings(args)})
}

func (a *AOF) AppendTenantCreate(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	return a.AppendTenantCreateLocked(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
}

func (a *AOF) AppendTenantCreateLocked(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	return a.appendLocked(AOFEntry{Type: "tenant_create", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, Password: password, MemoryLimitBytes: memoryLimit, QPSLimit: qpsLimit, TPSLimit: tpsLimit})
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
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file == nil {
		return errors.New("aof is not open")
	}
	if _, err := a.file.Write(data); err != nil {
		return err
	}
	if a.fsync == AOFSyncAlways {
		return a.file.Sync()
	}
	return nil
}

// appendLocked 供控制面路径使用，调用方已持有 seqMu 写锁。
func (a *AOF) appendLocked(entry AOFEntry) error {
	return a.appendEntry(entry)
}

func (a *AOF) Rewrite(rdb *RDB) error {
	if rdb == nil {
		return errors.New("rdb is required for aof rewrite")
	}
	// rewrite 会截断整个文件，必须独占顺序屏障，阻塞所有数据命令的追加
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file == nil {
		return errors.New("aof is not open")
	}
	if err := rdb.Dump(); err != nil {
		return err
	}
	if err := a.file.Truncate(0); err != nil {
		return err
	}
	if _, err := a.file.Seek(0, 0); err != nil {
		return err
	}
	return a.syncLocked()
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
			return fmt.Errorf("aof replay line %d: %w", line, err)
		}
		if err := a.replayEntry(entry); err != nil {
			return fmt.Errorf("aof replay line %d: %w", line, err)
		}
	}
	return scanner.Err()
}

func (a *AOF) replayEntry(entry AOFEntry) error {
	switch entry.Type {
	case "tenant_create":
		err := a.manager.CreateTenant(entry.InstanceID, entry.Password, entry.MemoryLimitBytes, entry.QPSLimit, entry.TPSLimit)
		if err == redis.ErrTenantExists {
			return nil
		}
		return err
	case "tenant_update":
		tenant, err := a.manager.GetTenant(entry.InstanceID)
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
		err := a.manager.DeleteTenant(entry.InstanceID)
		if err == redis.ErrTenantNotFound {
			return nil
		}
		return err
	case "redis":
		return redis.ReplayCommand(a.manager, entry.InstanceID, entry.DB, entry.Command, entry.Args)
	default:
		return fmt.Errorf("unknown aof entry type %q", entry.Type)
	}
}

func cloneStrings(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}
