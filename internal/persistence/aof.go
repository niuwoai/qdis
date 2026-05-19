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
type AOF struct {
	path    string
	fsync   string
	manager *redis.TenantManager

	mu       sync.Mutex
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
	a.mu.Lock()
	defer a.mu.Unlock()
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
	a.mu.Lock()
	if a.ticker != nil {
		a.ticker.Stop()
		a.ticker = nil
	}
	file := a.file
	a.file = nil
	a.mu.Unlock()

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
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.syncLocked()
}

func (a *AOF) syncLocked() error {
	if a.file == nil {
		return nil
	}
	return a.file.Sync()
}

// Lock 阻塞 AOF 写入，用于把一组内存变更与 AOF 追加做成原子顺序。
func (a *AOF) Lock() {
	a.mu.Lock()
}

// Unlock 释放 AOF 写入锁。
func (a *AOF) Unlock() {
	a.mu.Unlock()
}

func (a *AOF) AppendRedis(instanceID string, db int, command string, args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.appendLocked(AOFEntry{Type: "redis", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, DB: db, Command: strings.ToUpper(command), Args: cloneStrings(args)})
}

func (a *AOF) AppendRedisLocked(instanceID string, db int, command string, args []string) error {
	return a.appendLocked(AOFEntry{Type: "redis", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, DB: db, Command: strings.ToUpper(command), Args: cloneStrings(args)})
}

func (a *AOF) AppendTenantCreate(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.AppendTenantCreateLocked(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
}

func (a *AOF) AppendTenantCreateLocked(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	return a.appendLocked(AOFEntry{Type: "tenant_create", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID, Password: password, MemoryLimitBytes: memoryLimit, QPSLimit: qpsLimit, TPSLimit: tpsLimit})
}

func (a *AOF) AppendTenantUpdate(instanceID string, memoryLimit *int64, qpsLimit, tpsLimit *int, password *string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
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
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.AppendTenantDeleteLocked(instanceID)
}

func (a *AOF) AppendTenantDeleteLocked(instanceID string) error {
	return a.appendLocked(AOFEntry{Type: "tenant_delete", AtUnixNano: time.Now().UnixNano(), InstanceID: instanceID})
}

func (a *AOF) appendLocked(entry AOFEntry) error {
	if a.file == nil {
		return errors.New("aof is not open")
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err := a.file.Write(data); err != nil {
		return err
	}
	if a.fsync == AOFSyncAlways {
		return a.file.Sync()
	}
	return nil
}

func (a *AOF) Rewrite(rdb *RDB) error {
	if rdb == nil {
		return errors.New("rdb is required for aof rewrite")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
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
