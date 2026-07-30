package redis

import (
	"sync"
	"testing"
)

const protocolBenchClients = 50

// runFixedClients 把 b.N 次操作均匀分给固定数量的客户端 goroutine。
// 相比 b.RunParallel，这更贴近 redis-benchmark -c 50，也避免不同
// GOMAXPROCS 下客户端数量跟着变化。
func runFixedClients(b *testing.B, clients int, fn func()) {
	b.Helper()
	var wg sync.WaitGroup
	wg.Add(clients)
	for client := 0; client < clients; client++ {
		n := b.N / clients
		if client < b.N%clients {
			n++
		}
		go func() {
			defer wg.Done()
			for i := 0; i < n; i++ {
				fn()
			}
		}()
	}
	wg.Wait()
}

// BenchmarkTenantManagerGetTenantContended50 衡量 P=1、50 连接共同查找
// 同一租户时的控制面开销。GetTenant 位于每条已认证命令的必经路径。
func BenchmarkTenantManagerGetTenantContended50(b *testing.B) {
	manager := NewTenantManager()
	if err := manager.CreateTenant("bench", "p", 1<<30, 0, 0); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(manager.Close)

	b.ReportAllocs()
	b.ResetTimer()
	runFixedClients(b, protocolBenchClients, func() {
		tenant, err := manager.GetTenant("bench")
		if err != nil || tenant == nil {
			b.Fatal("tenant lookup failed")
		}
	})
}

// BenchmarkRateCounterContended50 衡量同一租户的 50 个连接共同更新 QPS
// 窗口时的原子争用。limit 取足够大，基准期间只走放行路径。
func BenchmarkRateCounterContended50(b *testing.B) {
	var counter rateCounter
	const bucket = uint32(42)
	const limit = int64(1 << 30)
	counter.state.Store(packRateState(bucket, 0))

	b.ReportAllocs()
	b.ResetTimer()
	runFixedClients(b, protocolBenchClients, func() {
		if !counter.allow(limit, bucket) {
			b.Fatal("unexpected rate limit")
		}
	})
}
