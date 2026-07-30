package redis

import (
	"strconv"
	"testing"
)

// 并发基准：衡量单个租户在多核下的命令吞吐。
//
// 这组基准是 P1 并发改造的验收依据，长期保留用于发现性能回归。
// 关注点不是绝对数值（受机器影响大），而是 **-cpu 1 与 -cpu 8 的比值**：
// 理想情况下读命令应随核数接近线性提升，若 8 核反而更慢，说明存在锁护航。
//
// 运行：
//
//	go test ./internal/redis -run XXX -bench Concurrent -cpu 1,2,4,8 -benchtime 300ms

// benchServer 构造一个不受配额干扰的租户（限额调到足够大）
func benchServer(b testing.TB) (*Server, *TenantStore, *RedisDB) {
	b.Helper()
	m := NewTenantManager()
	if err := m.CreateTenant("bench", "p", 1<<40, 1<<30, 1<<30); err != nil {
		b.Fatalf("创建租户失败: %v", err)
	}
	tenant, err := m.GetTenant("bench")
	if err != nil {
		b.Fatalf("获取租户失败: %v", err)
	}
	b.Cleanup(func() { _ = m.DeleteTenant("bench") })
	return NewServer(":0", m), tenant, tenant.GetDB(0)
}

// execFull 走与线上一致的完整路径：先限流计数，再执行命令。
// 只调 routeCommand 会漏掉 CheckQPS/CheckTPS 的锁开销，而那正是热点之一。
func execFull(s *Server, tenant *TenantStore, db *RedisDB, conn *benchDiscardConn, write bool, cmd string, args ...string) {
	if tenant.CheckQPS() != nil {
		return
	}
	if write && tenant.CheckTPS() != nil {
		return
	}
	s.routeCommand(conn, tenant, db, cmd, args)
}

// benchDiscardConn 丢弃所有响应，避免把编码开销算进基准
type benchDiscardConn struct{ replayConn }

func BenchmarkConcurrentGET(b *testing.B) {
	s, tenant, db := benchServer(b)
	seed := &benchDiscardConn{}
	for i := 0; i < 100; i++ {
		s.routeCommand(seed, tenant, db, "SET", []string{"key:" + strconv.Itoa(i), "value"})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := &benchDiscardConn{}
		i := 0
		for pb.Next() {
			execFull(s, tenant, db, conn, false, "GET", "key:"+strconv.Itoa(i%100))
			i++
		}
	})
}

func BenchmarkConcurrentSET(b *testing.B) {
	s, tenant, db := benchServer(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := &benchDiscardConn{}
		i := 0
		for pb.Next() {
			execFull(s, tenant, db, conn, true, "SET", "key:"+strconv.Itoa(i%1000), "value")
			i++
		}
	})
}

// BenchmarkConcurrentMixed 模拟更接近真实的 9 读 1 写
func BenchmarkConcurrentMixed(b *testing.B) {
	s, tenant, db := benchServer(b)
	seed := &benchDiscardConn{}
	for i := 0; i < 1000; i++ {
		s.routeCommand(seed, tenant, db, "SET", []string{"key:" + strconv.Itoa(i), "value"})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := &benchDiscardConn{}
		i := 0
		for pb.Next() {
			key := "key:" + strconv.Itoa(i%1000)
			if i%10 == 0 {
				execFull(s, tenant, db, conn, true, "SET", key, "value")
			} else {
				execFull(s, tenant, db, conn, false, "GET", key)
			}
			i++
		}
	})
}

// BenchmarkConcurrentGETWithTTL 覆盖带 TTL 的读：过期判定曾经强制走独占写锁
func BenchmarkConcurrentGETWithTTL(b *testing.B) {
	s, tenant, db := benchServer(b)
	seed := &benchDiscardConn{}
	for i := 0; i < 100; i++ {
		s.routeCommand(seed, tenant, db, "SET",
			[]string{"key:" + strconv.Itoa(i), "value", "EX", "3600"})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		conn := &benchDiscardConn{}
		i := 0
		for pb.Next() {
			execFull(s, tenant, db, conn, false, "GET", "key:"+strconv.Itoa(i%100))
			i++
		}
	})
}

// BenchmarkManyTenantsIdle 衡量大量空闲租户的常驻开销。
// 每个租户一个过期清理 goroutine 时，这个基准会随租户数明显劣化。
func BenchmarkManyTenantsIdle(b *testing.B) {
	const tenants = 500
	m := NewTenantManager()
	for i := 0; i < tenants; i++ {
		if err := m.CreateTenant("t"+strconv.Itoa(i), "p", 1<<30, 1<<30, 1<<30); err != nil {
			b.Fatalf("创建租户失败: %v", err)
		}
	}
	b.Cleanup(func() {
		for i := 0; i < tenants; i++ {
			_ = m.DeleteTenant("t" + strconv.Itoa(i))
		}
	})

	s := NewServer(":0", m)
	tenant, _ := m.GetTenant("t0")
	db := tenant.GetDB(0)
	conn := &benchDiscardConn{}
	s.routeCommand(conn, tenant, db, "SET", []string{"k", "v"})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		execFull(s, tenant, db, conn, false, "GET", "k")
	}
}

// BenchmarkZRangeTop1LargeSet 盯住有序集合的范围查询复杂度。
//
// 改造前 SortedSet 是一个 map，ZRANGE 每次都要全量排序：10 万成员取 top1
// 需要 33 毫秒，而且全程占着租户读锁。换成 btree 索引后应为 O(log N)，
// 10k 与 100k 的耗时应当接近；若这里重新出现随规模线性增长的趋势，
// 说明范围查询又退化回了全量扫描。
func benchZRangeTop1(b *testing.B, n int) {
	s, tenant, db := benchServer(b)
	conn := &benchDiscardConn{}

	args := make([]string, 0, n*2+1)
	args = append(args, "z")
	for i := 0; i < n; i++ {
		args = append(args, strconv.Itoa(i), "m"+strconv.Itoa(i))
	}
	s.routeCommand(conn, tenant, db, "ZADD", args)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.routeCommand(conn, tenant, db, "ZRANGE", []string{"z", "0", "0"})
	}
}

func BenchmarkZRangeTop1_10k(b *testing.B)  { benchZRangeTop1(b, 10000) }
func BenchmarkZRangeTop1_100k(b *testing.B) { benchZRangeTop1(b, 100000) }

// BenchmarkZAddExisting 覆盖「改分值」这条路径：它要先从树里摘掉旧节点
// 再插回新位置，是有序集合写入里最重的一种。
func BenchmarkZAddExisting(b *testing.B) {
	s, tenant, db := benchServer(b)
	conn := &benchDiscardConn{}
	for i := 0; i < 100000; i++ {
		s.routeCommand(conn, tenant, db, "ZADD", []string{"z", strconv.Itoa(i), "m" + strconv.Itoa(i)})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.routeCommand(conn, tenant, db, "ZADD",
			[]string{"z", strconv.Itoa(i % 100000), "m" + strconv.Itoa(i%100000)})
	}
}

// BenchmarkLPushLargeList 盯住列表头部插入的复杂度。
//
// 改造前列表是 []string，LPUSH 每次都 make 新切片再整体拷贝：
// 10 万元素的列表单次 LPUSH 需要 2.7 毫秒，建队列整体退化成 O(N²)。
// 换成环形缓冲后应为 O(1) 摊还，两个规模的耗时应当接近。
func benchLPush(b *testing.B, n int) {
	s, tenant, db := benchServer(b)
	conn := &benchDiscardConn{}
	for i := 0; i < n; i++ {
		s.routeCommand(conn, tenant, db, "RPUSH", []string{"L", "v"})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.routeCommand(conn, tenant, db, "LPUSH", []string{"L", "v"})
	}
}

func BenchmarkLPush_10k(b *testing.B)  { benchLPush(b, 10000) }
func BenchmarkLPush_100k(b *testing.B) { benchLPush(b, 100000) }

// BenchmarkQueueChurn 模拟队列用法：一端压一端弹，长度稳定。
// 旧实现里 LPOP 的切片前移不会释放底层数组，这个场景内存只涨不落。
func BenchmarkQueueChurn(b *testing.B) {
	s, tenant, db := benchServer(b)
	conn := &benchDiscardConn{}
	for i := 0; i < 1000; i++ {
		s.routeCommand(conn, tenant, db, "RPUSH", []string{"Q", "seed"})
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s.routeCommand(conn, tenant, db, "RPUSH", []string{"Q", "payload"})
		s.routeCommand(conn, tenant, db, "LPOP", []string{"Q"})
	}
}
