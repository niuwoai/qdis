package redis

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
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
	path      string
}

func newTenantDiskKV(instanceID, basePath string) *tenantDiskKV {
	sum := sha256.Sum256([]byte(instanceID))
	return &tenantDiskKV{path: filepath.Join(basePath, hex.EncodeToString(sum[:16]))}
}

func (s *tenantDiskKV) databaseUnsafe() (*pebble.DB, error) {
	if db := s.db.Load(); db != nil {
		return db, nil
	}
	s.openMu.Lock()
	defer s.openMu.Unlock()
	if db := s.db.Load(); db != nil {
		return db, nil
	}
	if err := os.MkdirAll(s.path, 0o750); err != nil {
		return nil, fmt.Errorf("create disk KV directory: %w", err)
	}
	db, err := pebble.Open(s.path, &pebble.Options{})
	if err != nil {
		return nil, fmt.Errorf("open disk KV: %w", err)
	}
	s.db.Store(db)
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
		return nil, fmt.Errorf("read disk KV: %w", err)
	}
	out := make([]byte, len(value))
	copy(out, value)
	if err := closer.Close(); err != nil {
		return nil, fmt.Errorf("close disk KV value: %w", err)
	}
	return out, nil
}

func (s *tenantDiskKV) set(dbIndex int, key string, value []byte) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	if err := db.Set(diskStringKey(dbIndex, key), value, pebble.NoSync); err != nil {
		return fmt.Errorf("write disk KV: %w", err)
	}
	return nil
}

func (s *tenantDiskKV) delete(dbIndex int, key string) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return db.Delete(diskStringKey(dbIndex, key), pebble.NoSync)
}

func (s *tenantDiskKV) clearDB(dbIndex int) error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return db.DeleteRange([]byte{byte(dbIndex), 0}, []byte{byte(dbIndex), 1}, pebble.NoSync)
}

func (s *tenantDiskKV) clearAll() error {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	db, err := s.databaseUnsafe()
	if err != nil {
		return err
	}
	return db.DeleteRange([]byte{0, 0}, []byte{NumDBs, 0}, pebble.NoSync)
}

func (s *tenantDiskKV) close() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	db := s.db.Swap(nil)
	if db == nil {
		return nil
	}
	return db.Close()
}

func (s *tenantDiskKV) destroy() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	db := s.db.Swap(nil)
	if db != nil {
		if err := db.Close(); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(s.path); err != nil {
		return err
	}
	return nil
}
