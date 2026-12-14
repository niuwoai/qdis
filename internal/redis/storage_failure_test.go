package redis

import (
	"errors"
	"maps"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/v2"
)

// 使用独立临时目录，不修改全局配置，也不启动过期回收器。
func newStorageFixture(t *testing.T, mode StorageMode) (*Server, *TenantStore, *RedisDB) {
	t.Helper()
	m := NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(m.Close)
	if err := m.CreateTenantWithStorageMode("storage-test", "", 1<<20, 10000, 10000, mode); err != nil {
		t.Fatal(err)
	}
	tenant, err := m.GetTenant("storage-test")
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(":0", m), tenant, tenant.GetDB(0)
}

func requireStorageReply(t *testing.T, s *Server, db *RedisDB, want string, cmd string, args ...string) {
	t.Helper()
	got, null := run(s, db.tenant, db, cmd, args...)
	if null || got != want {
		t.Fatalf("%s 返回 %q (null=%v)，期望 %q", cmd, got, null, want)
	}
}

func TestDiskKVUnavailableStaysFailed(t *testing.T) {
	s, tenant, db := newStorageFixture(t, StorageModeDiskKV)
	// 普通文件不能作为目录，避免权限测试在高权限用户下失效。
	file, err := os.CreateTemp(t.TempDir(), "blocked")
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	tenant.diskKV.path = file.Name()
	requireStorageReply(t, s, db, errMsgDiskKV, "SET", "k", "value", "EX", "60")
	first := tenant.StorageError()
	var pathErr *os.PathError
	if !errors.As(first, &pathErr) || strings.Contains(first.Error(), file.Name()) || s.manager.StorageError() != first {
		t.Fatal("租户与管理器未保存相同的脱敏存储故障")
	}
	// 即使目录重新可用，也不能忘掉首个故障并继续写入。
	tenant.diskKV.path = t.TempDir()
	for _, cmd := range [][]string{
		{"GET", "k"}, {"SET", "k", "retry"}, {"COPY", "k", "dst", "REPLACE"},
		{"MGET", "k", "other"}, {"MSET", "a", "one", "b", "two"}, {"DEL", "k"},
	} {
		requireStorageReply(t, s, db, errMsgDiskKV, cmd[0], cmd[1:]...)
	}
	if tenant.StorageError() != first || len(db.entries)+len(db.order)+len(db.ttlKeys) != 0 || tenant.GetUsedBytes() != 0 {
		t.Fatal("磁盘创建失败后仍有写入、记账或错误被覆盖")
	}
	if err := s.manager.CreateTenant("healthy", "", 1024, 100, 100); err != nil {
		t.Fatal(err)
	}
	healthy, err := s.manager.GetTenant("healthy")
	if err != nil {
		t.Fatal(err)
	}
	requireStorageReply(t, s, healthy.GetDB(0), "OK", "SET", "k", "v")
}

func TestDiskKVIndexedReadFailure(t *testing.T) {
	for _, cmd := range [][]string{
		{"GET", "src"}, {"MGET", "dst", "src"}, {"DUMP", "src"}, {"GETDEL", "src"},
		{"SET", "src", "new", "GET"}, {"COPY", "src", "dst", "REPLACE"},
		{"RENAME", "src", "dst"}, {"MOVE", "src", "1"}, {"APPEND", "src", "more"},
		{"INCR", "src"}, {"SETRANGE", "src", "0", "new"}, {"snapshot"},
	} {
		t.Run(cmd[0], func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, StorageModeDiskKV)
			if _, null := run(s, tenant, db, "GET", "absent"); !null || tenant.StorageError() != nil {
				t.Fatal("缺失键应返回空回复")
			}
			requireStorageReply(t, s, db, "OK", "SET", "src", "", "EX", "60")
			requireStorageReply(t, s, db, "", "GET", "src")
			requireStorageReply(t, s, db, "OK", "SET", "dst", "existing", "EX", "120")
			before, ttl := tenant.GetUsedBytes(), maps.Clone(db.ttlKeys)
			// 模拟 Pebble 记录缺失、元数据仍在，必须与用户查询不存在的键区分。
			if err := tenant.diskKV.delete(0, "src"); err != nil {
				t.Fatal(err)
			}
			if cmd[0] == "snapshot" {
				tenant.RLock()
				err := db.VisitForPersistence(func(item PersistenceEntry) {
					if item.Key == "src" {
						t.Error("不应向快照发送缺失的磁盘值")
					}
				})
				tenant.RUnlock()
				if !errors.Is(err, pebble.ErrNotFound) {
					t.Fatal("快照未返回磁盘错误")
				}
			} else {
				conn := &txConn{}
				s.routeCommand(conn, tenant, db, cmd[0], cmd[1:])
				if len(conn.items) != 1 || len(conn.errs) != 1 || conn.errs[0] != errMsgDiskKV {
					t.Fatal("磁盘读取失败应只产生一个错误帧，不能输出成功响应或残缺数组")
				}
			}
			if !errors.Is(s.manager.StorageError(), pebble.ErrNotFound) || before != tenant.GetUsedBytes() || !maps.Equal(ttl, db.ttlKeys) || len(db.entries) != 2 || tenant.GetDB(1).GetKeyCount() != 0 {
				t.Fatal("读取失败后未保留错误、旧值索引、TTL 或账目")
			}
			requireDiskRecord(t, tenant.diskKV.db.Load(), 0, "dst", "existing")
		})
	}
}

func requireDiskRecord(t *testing.T, raw *pebble.DB, index int, key, want string) {
	t.Helper()
	value, closer, err := raw.Get(diskStringKey(index, key))
	if err != nil {
		t.Fatal(err)
	}
	if string(value) != want {
		t.Error("磁盘上的原始值被改变")
	}
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDiskKVReadOnlyPreservesBothKeys(t *testing.T) {
	payload, err := encodeDump(dumpPayload{Type: "string", Str: "replacement"})
	if err != nil {
		t.Fatal(err)
	}
	for _, cmd := range [][]string{
		{"SET", "src", "changed"}, {"COPY", "src", "dst", "REPLACE"}, {"COPY", "list", "dst", "REPLACE"},
		{"RENAME", "src", "dst"}, {"RENAME", "list", "dst"}, {"RENAMENX", "src", "new"}, {"MOVE", "src", "1"},
		{"MSET", "src", "changed", "list", "changed"}, {"MSETNX", "new", "a", "other", "b"},
		{"RESTORE", "dst", "0", string(payload), "REPLACE"}, {"GETDEL", "src"}, {"DEL", "list", "src", "dst"},
		{"FLUSHDB"}, {"FLUSHALL"}, {"reset"},
	} {
		t.Run(cmd[0]+"-"+cmd[min(1, len(cmd)-1)], func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, StorageModeDiskKV)
			requireStorageReply(t, s, db, "OK", "SET", "src", "original", "EX", "60")
			requireStorageReply(t, s, db, "OK", "SET", "dst", "existing", "EX", "120")
			requireStorageReply(t, s, db, "1", "RPUSH", "list", "item")
			before, ttl := tenant.GetUsedBytes(), maps.Clone(db.ttlKeys)
			entries := make(map[string]entry)
			for key, e := range db.entries {
				entries[key] = *e
			}
			// 真实只读 Pebble 允许读到源值，随后拒绝目标写入或批次提交。
			store := tenant.diskKV
			if err := store.close(); err != nil {
				t.Fatal(err)
			}
			raw, err := pebble.Open(store.path, &pebble.Options{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			store.db.Store(raw)
			if cmd[0] == "reset" {
				tenant.Lock()
				err := db.ResetForPersistence(0)
				tenant.Unlock()
				if !errors.Is(err, pebble.ErrReadOnly) {
					t.Fatal("快照重置应返回只读错误")
				}
			} else {
				requireStorageReply(t, s, db, errMsgDiskKV, cmd[0], cmd[1:]...)
			}
			if !errors.Is(tenant.StorageError(), pebble.ErrReadOnly) || before != tenant.GetUsedBytes() || !maps.Equal(ttl, db.ttlKeys) || len(db.entries) != len(entries) || tenant.GetDB(1).GetKeyCount() != 0 {
				t.Fatal("只读失败后未保留错误、原视图、TTL 或账目")
			}
			for key, saved := range entries {
				if e := db.entries[key]; e == nil || !reflect.DeepEqual(saved, *e) || db.orderKeyUnsafe(e.position()) != key {
					t.Fatal("内存条目或迭代索引被更改")
				}
			}
			requireDiskRecord(t, raw, 0, "src", "original")
			requireDiskRecord(t, raw, 0, "dst", "existing")
		})
	}
}

func TestDiskKVAtomicCommandsAndCleanup(t *testing.T) {
	s, tenant, db := newStorageFixture(t, StorageModeDiskKV)
	requireStorageReply(t, s, db, "OK", "MSET", "src", "old", "dst", "to-replace", "src", "value")
	requireStorageReply(t, s, db, "1", "PEXPIRE", "src", "60000")
	expiry := db.ttlKeys["src"]
	requireStorageReply(t, s, db, "1", "COPY", "src", "dst", "REPLACE")
	requireStorageReply(t, s, db, "OK", "RENAME", "src", "moved")
	requireStorageReply(t, s, db, "1", "MOVE", "moved", "1")
	dst := tenant.GetDB(1)
	requireStorageReply(t, s, dst, "value", "GET", "moved")
	requireStorageReply(t, s, db, "value", "GET", "dst")
	if dst.ttlKeys["moved"] != expiry || db.ttlKeys["dst"] != expiry || tenant.GetUsedBytes() != keyBaseSize("dst")+keyBaseSize("moved")+2*ttlOverheadBytes {
		t.Fatal("复制或跨库移动导致 TTL 或账面用量漂移")
	}
	requireStorageReply(t, s, db, "1", "MSETNX", "a", "first", "a", "last", "b", "another")
	requireStorageReply(t, s, db, "last", "GET", "a")
	requireStorageReply(t, s, db, "2", "DEL", "a", "a", "b")
	requireStorageReply(t, s, db, "OK", "FLUSHDB")
	requireStorageReply(t, s, dst, "value", "GET", "moved")
	for _, key := range []string{"src", "dst", "moved", "a", "b"} {
		if val, err := tenant.diskKV.get(0, key); err != nil || val != nil {
			t.Fatal("清库或跨库操作后磁盘上仍存在旧键")
		}
	}
	requireStorageReply(t, s, dst, "OK", "FLUSHALL")
	if val, err := tenant.diskKV.get(1, "moved"); err != nil || val != nil || tenant.GetUsedBytes() != 0 {
		t.Fatal("FLUSHALL 未清空磁盘或账面用量")
	}
}

func TestDiskKVConcurrentFailureSticky(t *testing.T) {
	s, tenant, db := newStorageFixture(t, StorageModeDiskKV)
	requireStorageReply(t, s, db, "OK", "SET", "k", "value")
	if err := tenant.diskKV.delete(0, "k"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if got, _ := run(s, tenant, db, "GET", "k"); got != errMsgDiskKV || s.manager.StorageError() != tenant.StorageError() {
				t.Error("并发故障查询结果不一致")
			}
		})
	}
	wg.Wait()
}
