package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

// RDB RDB 持久化管理器
type RDB struct {
	path     string
	interval time.Duration
	manager  *redis.TenantManager
	mu       sync.Mutex
	ticker   *time.Ticker
	stopCh   chan struct{}
	stopOnce sync.Once // 确保 stopCh 只关闭一次
}

// NewRDB 创建 RDB 管理器
func NewRDB(path string, intervalMinutes int, manager *redis.TenantManager) *RDB {
	if intervalMinutes <= 0 {
		intervalMinutes = 5
	}
	return &RDB{
		path:     path,
		interval: time.Duration(intervalMinutes) * time.Minute,
		manager:  manager,
		stopCh:   make(chan struct{}),
	}
}

// Start 启动定时快照
func (r *RDB) Start() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 防止重复启动 goroutine
	if r.ticker != nil {
		return
	}

	ticker := time.NewTicker(r.interval)
	r.ticker = ticker
	go func() {
		for {
			select {
			case <-ticker.C:
				if err := r.Dump(); err != nil {
					logger.Error("error dumping RDB", "error", err, "path", r.path)
				}
			case <-r.stopCh:
				return
			}
		}
	}()
}

// Stop 停止定时快照
func (r *RDB) Stop() {
	r.mu.Lock()
	if r.ticker != nil {
		r.ticker.Stop()
		r.ticker = nil
	}
	r.mu.Unlock()

	r.stopOnce.Do(func() {
		close(r.stopCh)
		// 最后保存一次
		if err := r.Dump(); err != nil {
			logger.Error("error dumping RDB on stop", "error", err, "path", r.path)
		} else {
			logger.Info("RDB dumped successfully", "path", r.path)
		}
	})
}

// Dump 保存快照
func (r *RDB) Dump() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	return writeAtomicWithBackupFunc(r.path, r.writeSnapshot)
}

// DumpWithTenantBarrier 与 Dump 相同，但在采集每个租户快照前、于该租户的
// AOF 屏障内回调 onTenant。AOF rewrite 用它精确划分「效果已含在快照里」与
// 「快照之后需保留」的增量条目。
func (r *RDB) DumpWithTenantBarrier(onTenant func(instanceID string)) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	return writeAtomicWithBackupFunc(r.path, func(out io.Writer) error {
		return r.writeSnapshotWithBarrier(out, onTenant)
	})
}

// Load 加载快照
func (r *RDB) Load() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	decoded, exists, primaryErr := decodeRDBFile(r.path)
	if primaryErr != nil {
		bakPath := backupPath(r.path)
		backup, backupExists, backupErr := decodeRDBFile(bakPath)
		if backupErr != nil {
			return fmt.Errorf("failed to load RDB and backup: primary=%w backup=%v", primaryErr, backupErr)
		}
		if !backupExists {
			return fmt.Errorf("failed to load RDB and no backup is available: %w", primaryErr)
		}
		decoded = backup
		exists = true
		logger.Warn(
			"loaded RDB backup after primary snapshot failed",
			"path", r.path,
			"backup", bakPath,
			"error", primaryErr,
		)
	}
	if !exists {
		return nil
	}
	for _, tenant := range decoded.tenants {
		r.manager.SetTenant(tenant)
	}
	if len(decoded.tenants) > 0 {
		logger.Info(
			"RDB loaded",
			"tenant_count", len(decoded.tenants),
			"format_version", decoded.version,
			"path", r.path,
		)
	}
	return nil
}

func writeAtomicWithBackup(path string, data []byte) error {
	return writeAtomicWithBackupFunc(path, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

// writeAtomicWithBackupFunc 把编码结果直接流入临时文件，同时保留原有的
// 「临时文件 fsync → 旧主文件复制为 .bak 并 fsync → 原子 rename → 目录
// fsync」顺序。write 返回前不会替换主快照。
func writeAtomicWithBackupFunc(path string, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create RDB directory: %w", err)
	}

	tmpPath := path + ".tmp"
	if err := writeAndSyncStream(tmpPath, 0644, write); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to write RDB: %w", err)
	}

	if err := copyFile(path, backupPath(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to write RDB backup: %w", err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to rename RDB: %w", err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("failed to sync RDB directory: %w", err)
	}
	return nil
}

func writeAndSyncStream(path string, perm os.FileMode, write func(io.Writer) error) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	buffered := bufio.NewWriterSize(f, 256*1024)
	writeErr := write(buffered)
	flushErr := buffered.Flush()
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if flushErr != nil {
		return flushErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func backupPath(path string) string {
	return path + ".bak"
}

func writeAndSyncFile(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	return syncDir(filepath.Dir(dst))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Path 返回快照文件路径。
func (r *RDB) Path() string { return r.path }
