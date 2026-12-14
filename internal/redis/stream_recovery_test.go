package redis_test

import (
	"path/filepath"
	"reflect"
	"testing"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

// 用真实二进制快照检验恢复计量、两级 PEL 及按需重建的游标索引。
func TestStreamGroupSnapshotAccounting(t *testing.T) {
	const tenantID = "stream-snapshot"
	for _, mode := range []redis.StorageMode{redis.StorageModeMemory, redis.StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			source := redis.NewTenantManagerForPersistence(t.TempDir())
			defer source.Close()
			if err := source.CreateTenantWithStorageMode(tenantID, "", 1<<20, 100, 100, mode); err != nil {
				t.Fatal(err)
			}
			run := func(m *redis.TenantManager, cmd string, args ...string) {
				t.Helper()
				if err := redis.ReplayCommand(m, tenantID, 0, cmd, args); err != nil {
					t.Fatalf("%s 失败，%v", cmd, err)
				}
			}
			run(source, "XADD", "s", "1-0", "f", "v")
			run(source, "XADD", "s", "2-0", "f", "v")
			run(source, "XGROUP", "CREATE", "s", "g", "0")
			run(source, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
			run(source, "XCLAIM", "s", "g", "other", "0", "1-0", "TIME", "1234", "RETRYCOUNT", "42")
			run(source, "XDEL", "s", "2-0")
			path := filepath.Join(t.TempDir(), "dump.rdb")
			if err := persistence.NewRDB(path, 1, source).Dump(); err != nil {
				t.Fatal(err)
			}
			restored := redis.NewTenantManagerForPersistence(t.TempDir())
			defer restored.Close()
			if err := persistence.NewRDB(path, 1, restored).Load(); err != nil {
				t.Fatal(err)
			}
			before, err := source.GetTenant(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			after, err := restored.GetTenant(tenantID)
			if err != nil {
				t.Fatal(err)
			}
			if after.GetUsedBytes() != before.GetUsedBytes() || !reflect.DeepEqual(before.GetDB(0).GetStreamKeys(), after.GetDB(0).GetStreamKeys()) {
				t.Fatal("快照恢复前后的组状态或配额不一致")
			}
			run(restored, "XREADGROUP", "GROUP", "g", "other", "STREAMS", "s", "0")
			run(restored, "XAUTOCLAIM", "s", "g", "new", "0", "0", "JUSTID")
			st := after.GetDB(0).GetStreamKeys()["s"]
			g := st.Groups["g"]
			p := g.Pending[redis.StreamID{Ms: 1}]
			if len(g.Pending) != 1 || p == nil || p.Consumer != "new" || p.DeliveryCount != 43 || after.GetUsedBytes() != after.EstimateMemory("s", st) {
				t.Fatal("恢复后的重投、认领、孤立 PEL 清理或账面用量不一致")
			}
			run(restored, "XACK", "s", "g", "1-0")
			run(restored, "DEL", "s")
			if after.GetUsedBytes() != 0 {
				t.Fatal("恢复后删除整条流未归还配额")
			}
		})
	}
}
