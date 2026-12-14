package persistence

import (
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

// mimicDispatch 按 server.dispatch 的加锁顺序执行一条写命令并追加 AOF：
// 顺序屏障读锁 → 租户 AOF 屏障 → 执行 → 追加。
func mimicDispatch(t *testing.T, aof *AOF, manager *redis.TenantManager, tenant *redis.TenantStore, instanceID, command string, args []string) {
	t.Helper()
	aof.RLock()
	defer aof.RUnlock()
	var execErr, appendErr error
	tenant.WithAOFBarrier(func() {
		execErr = redis.ReplayCommand(manager, instanceID, 0, command, args)
		if execErr == nil {
			appendErr = aof.AppendRedis(instanceID, 0, command, args)
		}
	})
	if execErr != nil {
		t.Errorf("exec %s: %v", command, execErr)
	}
	if appendErr != nil {
		t.Errorf("append %s: %v", command, appendErr)
	}
}

func liveStringValue(t *testing.T, manager *redis.TenantManager, instanceID, key string) string {
	t.Helper()
	tenant, err := manager.GetTenant(instanceID)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", instanceID, err)
	}
	tenant.RLock()
	defer tenant.RUnlock()
	return tenant.GetDB(0).GetStringKeys()[key]
}

// TestRewriteKeepsConcurrentWrites 在 rewrite 进行的同时持续执行非幂等的
// INCR，然后按「重启」路径（RDB Load + AOF Replay）恢复到新 manager，
// 校验计数与在线状态一致。分流有漏 → 计数偏小；快照与分流重叠 → 计数偏大。
func TestRewriteKeepsConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	manager := redis.NewTenantManager()
	defer manager.Close()

	const tenantCount = 4
	rdb := NewRDB(filepath.Join(dir, "dump.rdb"), 0, manager)
	aof := NewAOF(filepath.Join(dir, "appendonly.aof"), AOFSyncEverySec, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	defer aof.Close()

	tenants := make([]*redis.TenantStore, 0, tenantCount)
	for i := 0; i < tenantCount; i++ {
		id := fmt.Sprintf("tenant-%d", i)
		if err := aof.AppendTenantCreate(id, "pw", 64<<20, 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := manager.CreateTenantWithStorageMode(id, "pw", 64<<20, 0, 0, redis.StorageModeMemory); err != nil {
			t.Fatal(err)
		}
		tenant, err := manager.GetTenant(id)
		if err != nil {
			t.Fatal(err)
		}
		tenants = append(tenants, tenant)
		// 铺一些底数据，让每个租户的快照采集有实际耗时，
		// 增大 rewrite 与并发写交叠的概率
		for k := 0; k < 500; k++ {
			mimicDispatch(t, aof, manager, tenant, id, "SET", []string{"pad:" + strconv.Itoa(k), "value-" + strconv.Itoa(k)})
		}
	}

	// 每轮先写一条进入前缀，再让每个租户至少一条写入落在边界之后，其余写入
	// 与折叠并发。固定写入总量，避免慢机器上重放越慢、下一轮待重放记录越多。
	const rounds, writesAfterBoundary = 3, 512
	for round := range rounds {
		for i, tenant := range tenants {
			mimicDispatch(t, aof, manager, tenant, fmt.Sprintf("tenant-%d", i), "INCR", []string{"counter"})
		}
		var writers sync.WaitGroup
		aof.rewriteBoundaryHook = func() {
			var firstWrites sync.WaitGroup
			firstWrites.Add(len(tenants))
			for i, tenant := range tenants {
				writers.Go(func() {
					id := fmt.Sprintf("tenant-%d", i)
					for n := range writesAfterBoundary {
						mimicDispatch(t, aof, manager, tenant, id, "INCR", []string{"counter"})
						if n == 0 {
							firstWrites.Done()
						}
					}
				})
			}
			firstWrites.Wait()
		}
		err := aof.Rewrite(rdb)
		writers.Wait()
		if err != nil {
			t.Fatalf("Rewrite round %d: %v", round, err)
		}
	}
	if err := aof.Sync(); err != nil {
		t.Fatal(err)
	}

	// 按重启路径恢复：RDB 基线 + AOF 增量
	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(filepath.Join(dir, "dump.rdb"), 0, restored).Load(); err != nil {
		t.Fatal(err)
	}
	if err := NewAOF(filepath.Join(dir, "appendonly.aof"), AOFSyncEverySec, restored).Replay(); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < tenantCount; i++ {
		id := fmt.Sprintf("tenant-%d", i)
		want := strconv.Itoa(rounds * (1 + writesAfterBoundary))
		if got := liveStringValue(t, manager, id, "counter"); got != want {
			t.Errorf("%s live counter = %s, want %s", id, got, want)
		}
		if got := liveStringValue(t, restored, id, "counter"); got != want {
			t.Errorf("%s restored counter = %s, want %s (丢增量或双重应用)", id, got, want)
		}
		for k := 0; k < 500; k += 123 {
			key := "pad:" + strconv.Itoa(k)
			if got := liveStringValue(t, restored, id, key); got != "value-"+strconv.Itoa(k) {
				t.Errorf("%s restored %s = %q", id, key, got)
			}
		}
	}
}

// TestSetAutoRewriteBytesRuntime 验证运行时把阈值从「高不可及」调低后
// 自动 rewrite 会真的触发，且调回 0 后不再触发。
func TestSetAutoRewriteBytesRuntime(t *testing.T) {
	dir := t.TempDir()
	manager := redis.NewTenantManager()
	defer manager.Close()

	rdb := NewRDB(filepath.Join(dir, "dump.rdb"), 0, manager)
	aof := NewAOF(filepath.Join(dir, "appendonly.aof"), AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	aof.EnableAutoRewrite(1<<40, rdb) // 高到永远达不到
	initialEpoch, _ := aof.Position()
	if initialEpoch <= 0 {
		t.Fatalf("initial epoch = %d, want a positive epoch", initialEpoch)
	}

	if err := manager.CreateTenantWithStorageMode("t", "pw", 1<<20, 0, 0, redis.StorageModeMemory); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendTenantCreate("t", "pw", 1<<20, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendRedis("t", 0, "SET", []string{"k", "v"}); err != nil {
		t.Fatal(err)
	}
	if epoch, _ := aof.Position(); epoch != initialEpoch {
		t.Fatalf("epoch = %d before lowering threshold, want %d", epoch, initialEpoch)
	}

	aof.SetAutoRewriteBytes(1)
	if err := aof.AppendRedis("t", 0, "SET", []string{"k", "v2"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if epoch, _ := aof.Position(); epoch == initialEpoch+1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("auto rewrite did not trigger after threshold lowered at runtime")
		}
		time.Sleep(10 * time.Millisecond)
	}

	minBytes, _, _, _ := aof.AutoRewriteStatus()
	if minBytes != 1 {
		t.Fatalf("AutoRewriteStatus minBytes = %d, want 1", minBytes)
	}
	aof.SetAutoRewriteBytes(0)
	if minBytes, _, _, _ := aof.AutoRewriteStatus(); minBytes != 0 {
		t.Fatalf("threshold after disable = %d, want 0", minBytes)
	}
}
