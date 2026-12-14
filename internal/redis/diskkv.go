package redis

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/tidwall/redcon"
)

type StorageMode string

const (
	StorageModeDiskKV StorageMode = "disk_kv"
	StorageModeMemory StorageMode = "memory"
)

func ParseStorageMode(raw string) (StorageMode, bool) {
	switch StorageMode(raw) {
	case "", StorageModeDiskKV:
		return StorageModeDiskKV, true
	case StorageModeMemory:
		return StorageModeMemory, true
	default:
		return "", false
	}
}

var diskKVBasePath = "./data/disk-kv"

func ConfigureDiskKVBasePath(path string) {
	if path != "" {
		diskKVBasePath = path
	}
}

type tenantDiskKV struct {
	// lifecycle 只协调正常 I/O 与 Close/Destroy。Pebble 的 DB 支持并发读写，
	// 普通请求持读锁后直接并发进入 Pebble，不能再用一把互斥锁把所有 GET
	// 排成单行；关闭则持写锁，等待在途 I/O 完成。
	lifecycle sync.RWMutex
	openMu    sync.Mutex
	db        atomic.Pointer[pebble.DB]
	failure   atomic.Pointer[diskKVError]
	path      string
}

const errMsgDiskKV = "MISCONF disk KV storage unavailable"

// 只向上层暴露操作名，保留原因为 errors.Is/As 所用，避免泄露路径、键名或值。
type diskKVError struct {
	op    string
	cause error
}

func (e *diskKVError) Error() string { return "disk KV " + e.op + " failed" }
func (e *diskKVError) Unwrap() error { return e.cause }

// 首次故障后停止读写，避免重开数据库或随后成功的请求掩盖数据缺口。
func (s *tenantDiskKV) fail(op string, err error) error {
	if err == nil {
		return nil
	}
	s.failure.CompareAndSwap(nil, &diskKVError{op: op, cause: err})
	return s.failure.Load()
}

// StorageError 可在持有租户锁的快照、命令和恢复路径中查询。磁盘句柄在租户发布前初始化。
func (t *TenantStore) StorageError() error {
	if t.diskKV != nil {
		if err := t.diskKV.failure.Load(); err != nil {
			return err
		}
	}
	return nil
}

// StorageError 检查当前已发布的所有租户，避免与快照持锁顺序冲突。
func (m *TenantManager) StorageError() error {
	if index := m.tenantIndex.Load(); index != nil {
		for _, t := range *index {
			if err := t.StorageError(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *TenantStore) writeStorageError(conn redcon.Conn) bool {
	if t.StorageError() == nil {
		return false
	}
	conn.WriteError(errMsgDiskKV)
	return true
}

func newTenantDiskKV(instanceID, basePath string) *tenantDiskKV {
	sum := sha256.Sum256([]byte(instanceID))
	return &tenantDiskKV{path: filepath.Join(basePath, hex.EncodeToString(sum[:16]))}
}

func (s *tenantDiskKV) databaseUnsafe() (*pebble.DB, error) {
	if err := s.failure.Load(); err != nil {
		return nil, err
	}
	if db := s.db.Load(); db != nil {
		return db, nil
	}
	s.openMu.Lock()
	defer s.openMu.Unlock()
	if err := s.failure.Load(); err != nil {
		return nil, err
	}
	if db := s.db.Load(); db != nil {
		return db, nil
	}
	if err := os.MkdirAll(s.path, 0o750); err != nil {
		return nil, s.fail("create directory", err)
	}
	db, err := pebble.Open(s.path, &pebble.Options{
		EventListener: &pebble.EventListener{
			BackgroundError: func(err error) { s.fail("background operation", err) },
		},
	})
	if err != nil {
		return nil, s.fail("open", err)
	}
	s.db.Store(db)
	if failure := s.failure.Load(); failure != nil {
		return nil, failure
	}
	return db, nil
}

func diskStringKey(dbIndex int, key string) []byte {
	out := make([]byte, 2+len(key))
	out[0] = byte(dbIndex)
	out[1] = 0
	copy(out[2:], key)
	return out
}

func (s *tenantDiskKV) get(dbIndex int, key string) ([]byte, error) {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return nil, err
	}
	value, closer, err := db.Get(diskStringKey(dbIndex, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, s.fail("read", err)
	}
	// 空串必须是非 nil 的零长切片，nil 专指 Pebble 中不存在该记录。
	out := make([]byte, len(value))
	copy(out, value)
	if err := closer.Close(); err != nil {
		return nil, s.fail("close value", err)
	}
	return out, nil
}

// getIndexed 仅用于内存索引声明存在的字符串。找不到记录意味着索引与磁盘不一致。
func (s *tenantDiskKV) getIndexed(dbIndex int, key string) ([]byte, bool) {
	value, err := s.get(dbIndex, key)
	if err != nil {
		return nil, false
	}
	if value == nil {
		s.fail("read indexed value", pebble.ErrNotFound)
		return nil, false
	}
	return value, true
}

func (s *tenantDiskKV) set(dbIndex int, key string, value []byte) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return s.fail("write", db.Set(diskStringKey(dbIndex, key), value, pebble.NoSync))
}

// 同一次命令的多条磁盘变更只提交一次。调用方持有租户写锁，成功后才发布内存索引。
func (s *tenantDiskKV) batch(build func(*pebble.Batch) error) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	b := db.NewBatch()
	if err = build(b); err == nil && b.Count() != 0 {
		err = b.Commit(pebble.NoSync)
	}
	return s.fail("batch", errors.Join(err, b.Close()))
}

func (s *tenantDiskKV) move(srcDB int, src string, dstDB int, dst string, value []byte) error {
	return s.batch(func(b *pebble.Batch) error {
		if err := b.Set(diskStringKey(dstDB, dst), value, nil); err != nil {
			return err
		}
		return b.Delete(diskStringKey(srcDB, src), nil)
	})
}

func (s *tenantDiskKV) setMany(index int, values map[string]string) error {
	return s.batch(func(b *pebble.Batch) error {
		for key, value := range values {
			if err := b.Set(diskStringKey(index, key), exactBytes(value), nil); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *tenantDiskKV) deleteMany(index int, keys []string) error {
	if len(keys) == 1 {
		return s.delete(index, keys[0])
	}
	return s.batch(func(b *pebble.Batch) error {
		for _, key := range keys {
			if err := b.Delete(diskStringKey(index, key), nil); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *tenantDiskKV) delete(dbIndex int, key string) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return s.fail("delete", db.Delete(diskStringKey(dbIndex, key), pebble.NoSync))
}

func (s *tenantDiskKV) clearDB(dbIndex int) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return s.fail("clear DB", db.DeleteRange([]byte{byte(dbIndex), 0}, []byte{byte(dbIndex), 1}, pebble.NoSync))
}

func (s *tenantDiskKV) clearAll() error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return s.fail("clear all", db.DeleteRange([]byte{0, 0}, []byte{NumDBs, 0}, pebble.NoSync))
}

func (s *tenantDiskKV) close() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	db := s.db.Swap(nil)
	if db == nil {
		return nil
	}
	return s.fail("close", db.Close())
}

// retire 阻止切换快照前取得旧引用的请求在清理后重开旧目录。
func (s *tenantDiskKV) retire() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	defer s.fail("retired", os.ErrClosed)
	if db := s.db.Swap(nil); db != nil {
		return s.fail("close", db.Close())
	}
	return nil
}

func (s *tenantDiskKV) destroy() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	defer s.fail("retired", os.ErrClosed)
	db := s.db.Swap(nil)
	if db != nil {
		if err := db.Close(); err != nil {
			return s.fail("close", err)
		}
	}
	return s.fail("destroy", os.RemoveAll(s.path))
}
