package redis

import (
	"fmt"
	"testing"
	"time"
)

func TestRateCounterWindowing(t *testing.T) {
	var rc rateCounter
	const sec = uint32(1000)

	for i := 1; i <= 5; i++ {
		if !rc.allow(5, sec) {
			t.Fatalf("第 %d 次请求应放行（上限 5）", i)
		}
	}
	if rc.allow(5, sec) {
		t.Fatal("第 6 次请求应被拒绝")
	}
	if got := rc.current(sec); got != 5 {
		t.Fatalf("当前窗口计数应为 5，实际 %d", got)
	}

	// 进入下一秒后计数重置
	if !rc.allow(5, sec+1) {
		t.Fatal("新窗口的第 1 次请求应放行")
	}
	if got := rc.current(sec + 1); got != 1 {
		t.Fatalf("新窗口计数应为 1，实际 %d", got)
	}
	// 窗口已切换，读旧窗口应为 0
	if got := rc.current(sec); got != 0 {
		t.Fatalf("旧窗口计数应为 0，实际 %d", got)
	}
}

func TestRateCounterUnlimited(t *testing.T) {
	var rc rateCounter
	for i := 0; i < 1000; i++ {
		if !rc.allow(0, 42) {
			t.Fatal("limit <= 0 表示不限流，不应拒绝")
		}
	}
}

func TestRateCounterStaleCallerCannotMoveWindowBackward(t *testing.T) {
	var rc rateCounter
	rc.state.Store(packRateState(101, 2))

	if !rc.allow(5, 100) {
		t.Fatal("跨窗口被抢占的请求仍应计入较新的窗口并放行")
	}
	if got := rc.current(101); got != 3 {
		t.Fatalf("新窗口计数应为 3，实际 %d", got)
	}
	if got := rc.current(100); got != 0 {
		t.Fatalf("旧调用方不应把窗口倒拨，旧窗口计数实际为 %d", got)
	}

	// 验证 uint32 秒钟回绕：0 是 MaxUint32 后的下一窗口。
	rc.state.Store(packRateState(0, 1))
	if !rc.allow(5, ^uint32(0)) {
		t.Fatal("回绕后的新窗口不应被旧调用方倒拨")
	}
	if got := rc.current(0); got != 2 {
		t.Fatalf("回绕后窗口计数应为 2，实际 %d", got)
	}
}

// TestRateCounterConcurrentExactCount 验证并发下计数既不多也不少：
// 上限 N 时恰好放行 N 次。用锁实现时这是显然的，换成 CAS 后必须显式验证。
func TestRateCounterConcurrentExactCount(t *testing.T) {
	var rc rateCounter
	const limit = 500
	const goroutines = 16
	const perGoroutine = 200

	allowed := make(chan int, goroutines)
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		go func() {
			<-start
			n := 0
			for i := 0; i < perGoroutine; i++ {
				if rc.allow(limit, 7) {
					n++
				}
			}
			allowed <- n
		}()
	}
	close(start)

	total := 0
	for g := 0; g < goroutines; g++ {
		total += <-allowed
	}
	if total != limit {
		t.Fatalf("并发下应恰好放行 %d 次，实际 %d 次", limit, total)
	}
	if got := rc.current(7); got != limit {
		t.Fatalf("并发拒绝回滚后窗口计数应为 %d，实际 %d", limit, got)
	}
}

func TestTenantQPSLimitEnforced(t *testing.T) {
	m := NewTenantManager()
	defer m.Close()
	if err := m.CreateTenant("t", "p", 1<<30, 10, 5); err != nil {
		t.Fatal(err)
	}
	tenant, _ := m.GetTenant("t")

	allowed := 0
	for i := 0; i < 50; i++ {
		if tenant.CheckQPS() == nil {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("QPS 上限 10，应放行 10 次，实际 %d 次", allowed)
	}
	if got := tenant.GetCurrentQPS(); got != 10 {
		t.Fatalf("GetCurrentQPS 应为 10，实际 %d", got)
	}

	allowed = 0
	for i := 0; i < 50; i++ {
		if tenant.CheckTPS() == nil {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("TPS 上限 5，应放行 5 次，实际 %d 次", allowed)
	}
}

// TestBackgroundCollectorReclaimsExpiredKeys 验证后台抽样回收器能把
// 过期 key 真正删掉并归还内存配额。读命令不再负责删除，这条链路是唯一兜底。
func TestBackgroundCollectorReclaimsExpiredKeys(t *testing.T) {
	m := NewTenantManager()
	defer m.Close()
	if err := m.CreateTenant("t", "p", 1<<30, 1<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
	tenant, _ := m.GetTenant("t")
	db := tenant.GetDB(0)
	s := NewServer(":0", m)

	const n = 200
	for i := 0; i < n; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "value", "PX", "40")
	}
	if got := db.GetKeyCount(); got != n {
		t.Fatalf("写入后应有 %d 个 key，实际 %d", n, got)
	}
	usedBefore := tenant.GetUsedBytes()
	if usedBefore == 0 {
		t.Fatal("写入后 usedBytes 不应为 0")
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if db.GetKeyCount() == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if got := db.GetKeyCount(); got != 0 {
		t.Fatalf("过期 key 应被后台回收器清空，仍剩 %d 个", got)
	}
	if got := tenant.GetUsedBytes(); got != 0 {
		t.Fatalf("回收后 usedBytes 应归零，实际 %d", got)
	}
}

// TestReadDoesNotResurrectExpiredKey 验证读命令虽然不再删除过期 key，
// 但对外仍然表现为「不存在」。
func TestReadDoesNotResurrectExpiredKey(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "SET", "gone", "v", "PX", "1")
	time.Sleep(20 * time.Millisecond)

	if _, isNull := run(s, tenant, db, "GET", "gone"); !isNull {
		t.Fatal("GET 过期 key 应返回 nil")
	}
	if typ, _ := run(s, tenant, db, "TYPE", "gone"); typ != "none" {
		t.Fatalf("TYPE 过期 key 应返回 none，实际 %q", typ)
	}
	if n, _ := run(s, tenant, db, "EXISTS", "gone"); n != "0" {
		t.Fatalf("EXISTS 过期 key 应返回 0，实际 %s", n)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "gone"); ttl != "-2" {
		t.Fatalf("TTL 过期 key 应返回 -2，实际 %s", ttl)
	}
	keys, _ := scanAll(t, s, tenant, db)
	if len(keys) != 0 {
		t.Fatalf("SCAN 不应返回过期 key，实际 %v", keys)
	}

	// 再次写入同名 key 应从干净状态开始
	run(s, tenant, db, "SET", "gone", "fresh")
	if v, _ := run(s, tenant, db, "GET", "gone"); v != "fresh" {
		t.Fatalf("重新写入后应读到新值，实际 %q", v)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "gone"); ttl != "-1" {
		t.Fatalf("重新写入后不应继承旧 TTL，实际 %s", ttl)
	}
}

// TestCollectorSamplingIsBounded 确认单轮抽样的工作量有上界，
// 不会因为 keyspace 变大而线性变慢。
func TestCollectorSamplingIsBounded(t *testing.T) {
	s, tenant, db := newTestServer(t)
	for i := 0; i < 5000; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "v", "EX", "3600")
	}

	sampled, expired := db.collectExpiredRound()
	if sampled > expireSampleSize {
		t.Fatalf("单轮抽样不应超过 %d 个 key，实际 %d", expireSampleSize, sampled)
	}
	if expired != 0 {
		t.Fatalf("没有 key 过期，不应回收，实际回收 %d 个", expired)
	}
	if got := db.GetKeyCount(); got != 5000 {
		t.Fatalf("未过期的 key 不应被删除，剩余 %d", got)
	}
}
