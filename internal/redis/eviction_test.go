package redis

import (
	"fmt"
	"strings"
	"testing"
)

// evictionServer 构造一个内存上限很小的租户，便于用少量数据触发淘汰。
func evictionServer(t *testing.T, limit int64, policy EvictionPolicy) (*Server, *TenantStore, *RedisDB) {
	t.Helper()
	m := NewTenantManager()
	if err := m.CreateTenant("t", "p", limit, 1<<24, 1<<24); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	tenant, _ := m.GetTenant("t")
	tenant.SetEvictionPolicy(policy)
	return NewServer(":0", m), tenant, tenant.GetDB(0)
}

func TestParseEvictionPolicy(t *testing.T) {
	cases := map[string]EvictionPolicy{
		"":                 EvictNone,
		"noeviction":       EvictNone,
		"allkeys-lru":      EvictAllKeysLRU,
		"VOLATILE-LRU":     EvictVolatileLRU,
		"  allkeys-random": EvictAllKeysRandom,
		"volatile-random":  EvictVolatileRandom,
		"volatile-ttl":     EvictVolatileTTL,
	}
	for input, want := range cases {
		got, ok := ParseEvictionPolicy(input)
		if !ok || got != want {
			t.Fatalf("ParseEvictionPolicy(%q) = %v ok=%v，期望 %v", input, got, ok, want)
		}
	}
	if _, ok := ParseEvictionPolicy("allkeys-lfu"); ok {
		t.Fatal("未实现的 LFU 策略应被拒绝，而不是静默当成 noeviction")
	}
	if _, ok := ParseEvictionPolicy("bogus"); ok {
		t.Fatal("非法策略名应被拒绝")
	}
}

// TestNoEvictionKeepsCurrentBehaviour 默认策略必须与本版之前完全一致：
// 写满就报错，一个 key 都不删。这是升级不影响存量租户的前提。
func TestNoEvictionKeepsCurrentBehaviour(t *testing.T) {
	s, tenant, db := evictionServer(t, 2000, EvictNone)

	written := 0
	for i := 0; i < 200; i++ {
		r := zrun(s, tenant, db, "SET", fmt.Sprintf("k%03d", i), strings.Repeat("x", 50))
		if r.err != "" {
			if !strings.Contains(r.err, "memory limit") {
				t.Fatalf("应报内存超限，实际 %q", r.err)
			}
			break
		}
		written++
	}
	if written == 0 {
		t.Fatal("上限过小，测试本身没写进任何数据")
	}
	if got := db.GetKeyCount(); got != written {
		t.Fatalf("noeviction 不应删除任何 key：写入 %d 个，剩余 %d 个", written, got)
	}
	if n := tenant.EvictedKeys(); n != 0 {
		t.Fatalf("noeviction 不应产生淘汰，实际淘汰了 %d 个", n)
	}
}

// TestAllKeysLRUEvictsAndKeepsWriting 验证淘汰策略下写入可以持续进行。
func TestAllKeysLRUEvictsAndKeepsWriting(t *testing.T) {
	s, tenant, db := evictionServer(t, 4000, EvictAllKeysLRU)

	const total = 300
	value := strings.Repeat("x", 50)
	for i := 0; i < total; i++ {
		if r := zrun(s, tenant, db, "SET", fmt.Sprintf("k%03d", i), value); r.err != "" {
			t.Fatalf("第 %d 次写入失败：%q（淘汰策略下不应因内存报错）", i, r.err)
		}
	}

	if n := tenant.EvictedKeys(); n == 0 {
		t.Fatal("写入量远超上限，应当发生淘汰")
	}
	if used, limit := tenant.GetUsedBytes(), tenant.GetMemoryLimit(); used > limit {
		t.Fatalf("淘汰后仍超限：used=%d limit=%d", used, limit)
	}
	if got := db.GetKeyCount(); got == 0 || got >= total {
		t.Fatalf("应剩下部分 key，实际 %d 个（共写入 %d）", got, total)
	}
}

// TestLRUPrefersColdKeys 验证 LRU 确实偏向淘汰久未访问的 key。
//
// 抽样 LRU 是近似算法，不保证每次都淘汰绝对最冷的那个，因此这里比较的是
// 「持续访问的热点集合」与「写完就不管的冷数据」的存活率差异。
func TestLRUPrefersColdKeys(t *testing.T) {
	s, tenant, db := evictionServer(t, 6000, EvictAllKeysLRU)
	value := strings.Repeat("x", 50)

	hot := []string{"hot0", "hot1", "hot2", "hot3", "hot4"}
	for _, k := range hot {
		zrun(s, tenant, db, "SET", k, value)
	}

	// 反复读热点，同时不断写入冷数据挤压内存
	for i := 0; i < 300; i++ {
		for _, k := range hot {
			// 走 dispatch 才会更新 LRU 时钟
			sess := &txConn{}
			sess.ctx = &connCtx{instanceID: "t", authenticated: true, remoteAddr: "127.0.0.1:0"}
			s.dispatch(sess, makeCommand("GET", k))
		}
		advanceLRUClock()
		coldSess := &txConn{}
		coldSess.ctx = &connCtx{instanceID: "t", authenticated: true, remoteAddr: "127.0.0.1:0"}
		s.dispatch(coldSess, makeCommand("SET", fmt.Sprintf("cold%03d", i), value))
	}

	survivingHot := 0
	for _, k := range hot {
		if db.KeyExists(k) {
			survivingHot++
		}
	}
	if survivingHot < 3 {
		t.Fatalf("持续访问的 5 个热点只活下来 %d 个，LRU 没有起作用", survivingHot)
	}
}

// TestVolatilePoliciesOnlyEvictKeysWithTTL 验证 volatile-* 不碰无 TTL 的 key。
func TestVolatilePoliciesOnlyEvictKeysWithTTL(t *testing.T) {
	for _, policy := range []EvictionPolicy{EvictVolatileLRU, EvictVolatileRandom, EvictVolatileTTL} {
		t.Run(policy.String(), func(t *testing.T) {
			s, tenant, db := evictionServer(t, 5000, policy)
			value := strings.Repeat("x", 50)

			// 永久 key：无论如何都不该被淘汰
			persistent := []string{"keep0", "keep1", "keep2"}
			for _, k := range persistent {
				zrun(s, tenant, db, "SET", k, value)
			}
			// 大量带 TTL 的 key 制造内存压力
			for i := 0; i < 200; i++ {
				zrun(s, tenant, db, "SET", fmt.Sprintf("vol%03d", i), value, "EX", "3600")
			}

			for _, k := range persistent {
				if !db.KeyExists(k) {
					t.Fatalf("%s 淘汰了没有 TTL 的 key %s", policy, k)
				}
			}
			if n := tenant.EvictedKeys(); n == 0 {
				t.Fatalf("%s 应当淘汰了带 TTL 的 key", policy)
			}
		})
	}
}

// TestVolatilePolicyFallsBackToErrorWhenNothingEvictable 验证没有可淘汰对象时
// 仍然报错而不是无限循环——volatile-* 遇上全是永久 key 就是这种情况。
func TestVolatilePolicyFallsBackToErrorWhenNothingEvictable(t *testing.T) {
	s, tenant, db := evictionServer(t, 2000, EvictVolatileLRU)
	value := strings.Repeat("x", 50)

	sawError := false
	for i := 0; i < 200; i++ {
		if r := zrun(s, tenant, db, "SET", fmt.Sprintf("k%03d", i), value); r.err != "" {
			if !strings.Contains(r.err, "memory limit") {
				t.Fatalf("应报内存超限，实际 %q", r.err)
			}
			sawError = true
			break
		}
	}
	if !sawError {
		t.Fatal("全是永久 key 且策略为 volatile-lru 时，写满后应报错")
	}
	if n := tenant.EvictedKeys(); n != 0 {
		t.Fatalf("没有带 TTL 的 key 可淘汰，不应产生淘汰，实际 %d", n)
	}
}

// TestVolatileTTLEvictsNearestExpiryFirst 验证 volatile-ttl 优先淘汰最早过期的。
func TestVolatileTTLEvictsNearestExpiryFirst(t *testing.T) {
	s, tenant, db := evictionServer(t, 4000, EvictVolatileTTL)
	value := strings.Repeat("x", 50)

	// 先写一批长 TTL，再写一批短 TTL 制造压力
	for i := 0; i < 20; i++ {
		zrun(s, tenant, db, "SET", fmt.Sprintf("long%02d", i), value, "EX", "100000")
	}
	for i := 0; i < 200; i++ {
		zrun(s, tenant, db, "SET", fmt.Sprintf("short%03d", i), value, "EX", "100")
	}

	longAlive, shortAlive := 0, 0
	for i := 0; i < 20; i++ {
		if db.KeyExists(fmt.Sprintf("long%02d", i)) {
			longAlive++
		}
	}
	for i := 0; i < 200; i++ {
		if db.KeyExists(fmt.Sprintf("short%03d", i)) {
			shortAlive++
		}
	}
	// 短 TTL 的基数是长 TTL 的 10 倍，若策略生效，长 TTL 的存活比例应明显更高
	longRate := float64(longAlive) / 20
	shortRate := float64(shortAlive) / 200
	if longRate <= shortRate {
		t.Fatalf("volatile-ttl 应优先淘汰将更早过期的 key：长 TTL 存活率 %.2f，短 TTL 存活率 %.2f",
			longRate, shortRate)
	}
}

// TestEvictionKeepsIndexesConsistent 验证淘汰之后各索引仍然自洽。
// 淘汰走的是 deleteKeyUnsafe，若 lruClock 没有跟着 order 一起搬运，
// 后续抽样就会读到错位的访问时间。
func TestEvictionKeepsIndexesConsistent(t *testing.T) {
	s, tenant, db := evictionServer(t, 4000, EvictAllKeysLRU)
	value := strings.Repeat("x", 50)
	for i := 0; i < 300; i++ {
		zrun(s, tenant, db, "SET", fmt.Sprintf("k%03d", i), value)
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	if len(db.order) != len(db.keys) || len(db.orderPos) != len(db.keys) || len(db.lruClock) != len(db.keys) {
		t.Fatalf("索引长度不一致：keys=%d order=%d orderPos=%d lruClock=%d",
			len(db.keys), len(db.order), len(db.orderPos), len(db.lruClock))
	}
	for pos, key := range db.order {
		if db.orderPos[key] != pos {
			t.Fatalf("key %s 的反向索引错位：order 下标 %d，orderPos %d", key, pos, db.orderPos[key])
		}
		if _, ok := db.keys[key]; !ok {
			t.Fatalf("索引里残留已淘汰的 key: %s", key)
		}
	}
}

func TestEvictionPolicyRoundTripsThroughSnapshot(t *testing.T) {
	// 快照里存的是策略名，解析回来必须是同一个策略
	for p := EvictNone; p <= EvictVolatileTTL; p++ {
		parsed, ok := ParseEvictionPolicy(p.String())
		if !ok || parsed != p {
			t.Fatalf("策略 %v 经名称往返后变成 %v（ok=%v）", p, parsed, ok)
		}
	}
}
