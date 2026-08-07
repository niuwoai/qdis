package persistence

import (
	"path/filepath"
	"strconv"
	"testing"

	"qlite-redis/internal/redis"
)

// applyAndAppendIncr 在内存中执行 INCR 并同步写入 AOF，模拟在线写入路径。
func applyAndAppendIncr(t *testing.T, manager *redis.TenantManager, aof *AOF, tenantID string, times int) {
	t.Helper()
	for i := 0; i < times; i++ {
		if err := redis.ReplayCommand(manager, tenantID, 0, "INCR", []string{"counter"}); err != nil {
			t.Fatalf("ReplayCommand(INCR) error = %v", err)
		}
		if err := aof.AppendRedis(tenantID, 0, "INCR", []string{"counter"}); err != nil {
			t.Fatalf("AppendRedis(INCR) error = %v", err)
		}
	}
}

func recoverCounter(t *testing.T, rdbPath, aofPath string) string {
	t.Helper()
	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(rdbPath, 1, restored).Load(); err != nil {
		t.Fatalf("RDB Load() error = %v", err)
	}
	if err := NewAOF(aofPath, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatalf("AOF Replay() error = %v", err)
	}
	tenant, err := restored.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	tenant.RLock()
	got := tenant.GetDBForPersistence(0).GetStringKeys()["counter"]
	tenant.RUnlock()
	return got
}

// TestPeriodicDumpWithoutTruncationDoubleAppliesAOF 复现历史缺陷：AOF 开启时
// 若仍执行独立的周期 RDB Dump（不截断 AOF），重启后 rdb.Load()+aof.Replay()
// 会把 Dump 之前的 AOF 条目叠加到已含其效果的快照上，INCR 等非幂等命令被
// 双重应用。这正是 cmd/qlite-redis/main.go 中 `if aof == nil { rdb.Start() }`
// 门控存在的原因；本测试固化该失效模式，防止门控被误删。
func TestPeriodicDumpWithoutTruncationDoubleAppliesAOF(t *testing.T) {
	dir := t.TempDir()
	rdbPath := filepath.Join(dir, "dump.rdb")
	aofPath := filepath.Join(dir, "appendonly.aof")

	source := redis.NewTenantManager()
	if err := source.CreateTenant("tenant-a", "secret", 1<<20, 100, 100); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	aof := NewAOF(aofPath, AOFSyncAlways, source)
	if err := aof.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := aof.AppendTenantCreate("tenant-a", "secret", 1<<20, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}

	const beforeDump, afterDump = 5, 3
	applyAndAppendIncr(t, source, aof, "tenant-a", beforeDump)

	// 模拟旧版 rdb.Start() 的周期快照：只写 RDB，不动 AOF。
	if err := NewRDB(rdbPath, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	applyAndAppendIncr(t, source, aof, "tenant-a", afterDump)
	if err := aof.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	source.Close()

	got := recoverCounter(t, rdbPath, aofPath)
	want := strconv.Itoa(beforeDump + afterDump)
	doubled := strconv.Itoa(beforeDump + beforeDump + afterDump)
	if got == want {
		t.Fatalf("counter = %q：周期 Dump 与完整 AOF 叠加竟然恢复正确，说明恢复语义已变化，请重新评估 main.go 中的 rdb.Start() 门控是否仍必要", got)
	}
	if got != doubled {
		t.Fatalf("counter = %q, want doubled value %q（快照内 %d 次 INCR 被重放两遍）", got, doubled, beforeDump)
	}
}

// TestRewriteBaselineRecoversWithoutDoubleApply 对照用例：同样的写入序列，
// 基线推进改走 Rewrite（RDB 落盘与 AOF 截断在同一事务内），重启恢复计数正确。
func TestRewriteBaselineRecoversWithoutDoubleApply(t *testing.T) {
	dir := t.TempDir()
	rdbPath := filepath.Join(dir, "dump.rdb")
	aofPath := filepath.Join(dir, "appendonly.aof")

	source := redis.NewTenantManager()
	if err := source.CreateTenant("tenant-a", "secret", 1<<20, 100, 100); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	aof := NewAOF(aofPath, AOFSyncAlways, source)
	if err := aof.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := aof.AppendTenantCreate("tenant-a", "secret", 1<<20, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}

	const beforeRewrite, afterRewrite = 5, 3
	applyAndAppendIncr(t, source, aof, "tenant-a", beforeRewrite)

	if err := aof.Rewrite(NewRDB(rdbPath, 1, source)); err != nil {
		t.Fatalf("Rewrite() error = %v", err)
	}

	applyAndAppendIncr(t, source, aof, "tenant-a", afterRewrite)
	if err := aof.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	source.Close()

	if got, want := recoverCounter(t, rdbPath, aofPath), strconv.Itoa(beforeRewrite+afterRewrite); got != want {
		t.Fatalf("counter = %q, want %q", got, want)
	}
}
