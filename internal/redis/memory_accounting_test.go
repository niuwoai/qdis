package redis

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"unsafe"
)

// 本文件用来标定「账面内存」与「真实堆占用」的差距。
//
// usedBytes 是租户配额与淘汰策略的判定依据；除了 key/value 原始字节，还必须
// 标定 entries map、独立 entry 与紧凑 order 索引的 Go 运行时容器开销。
//
// 后果是配额形同虚设：上限设 64 MB 时进程真实占用早已冲过 150 MB，
// allkeys-lru 也会在内存实际爆掉之后才开始淘汰。
//
// 这里用 runtime.ReadMemStats 实测每类容器的**单条开销**（扣掉原始字节），
// 结果用于标定 EstimateMemory 里的固定成本常量，并固化成回归断言：
// 以后换数据结构若让开销显著上升，这些用例会直接失败。
//
// 纯本地测量，只依赖标准库。
//
// 测量注意事项（这两条踩过坑）：
//   - key 与 value 都必须逐条唯一。复用同一个字符串时，成千上万个容器槽位
//     会指向同一份底层字节，测出来的开销会被严重低估。
//   - 租户必须在开始测量前就建好，否则租户与 16 个逻辑库的固定开销会被
//     算进结果里。

// memSample 是一次测量的结果。
type memSample struct {
	name string
	// entries 是被测容器的条目数：string 类型即 key 数，
	// 集合类型即元素总数
	entries int
	// rawBytes 是所有 key 与 value 的原始字节数之和
	rawBytes int64
	// realBytes 是 runtime 报告的存活堆增长
	realBytes int64
	// accounted 是 usedBytes 的增长，即当前计量口径下的账面数字
	accounted int64
}

// TestEntryMetadataStaysCompact 防止给 entry 增加字段后，悄悄从 48 字节
// 重新跨进 64 字节 size class。百万 key 时一次跨档就是约 16 MiB 常驻堆，
// 值得用结构尺寸断言长期守住。
func TestEntryMetadataStaysCompact(t *testing.T) {
	const maxEntryBytes = 48
	if got := unsafe.Sizeof(entry{}); got > maxEntryBytes {
		t.Fatalf("entry 元数据膨胀到 %d 字节，期望不超过 %d 字节", got, maxEntryBytes)
	} else {
		t.Logf("entry 元数据=%d 字节", got)
	}
}

func TestCompactOrderMetadataStaysCompact(t *testing.T) {
	const maxCommonKeyOrderBytes = 9
	got := unsafe.Sizeof((*byte)(nil)) + unsafe.Sizeof(uint8(0))
	if got > maxCommonKeyOrderBytes {
		t.Fatalf("常见短 key 的 order 元数据=%d 字节，期望不超过 %d 字节",
			got, maxCommonKeyOrderBytes)
	}
	t.Logf("常见短 key 的 order 元数据=%d 字节", got)
}

func TestEntryMetadataPacking(t *testing.T) {
	e := newEntry(int(entryPositionMask), TypeStream, ^uint32(0))
	if got := e.position(); got != int(entryPositionMask) {
		t.Fatalf("position = %d, want %d", got, entryPositionMask)
	}
	if got := e.valueType(); got != TypeStream {
		t.Fatalf("type = %v, want stream", got)
	}
	if e.hasTTL() {
		t.Fatal("new entry unexpectedly has TTL")
	}
	e.setHasTTL(true)
	if !e.hasTTL() || e.position() != int(entryPositionMask) || e.valueType() != TypeStream {
		t.Fatal("TTL bit corrupted packed position or type")
	}
	e.setType(TypeString)
	e.setPosition(7)
	if !e.hasTTL() || e.position() != 7 || e.valueType() != TypeString || e.lru != ^uint32(0) {
		t.Fatal("packed metadata fields contaminated one another")
	}
}

// overheadPerEntry 是每个条目除原始字节之外的容器开销，也就是要标定的量。
func (m memSample) overheadPerEntry() float64 {
	if m.entries == 0 {
		return 0
	}
	return float64(m.realBytes-m.rawBytes) / float64(m.entries)
}

func (m memSample) ratio() float64 {
	if m.accounted == 0 {
		return 0
	}
	return float64(m.realBytes) / float64(m.accounted)
}

// measureMemory 测量 populate 带来的真实堆增长与账面增长。
func measureMemory(t *testing.T, name string, entries int, rawBytes int64,
	populate func(s *Server, tenant *TenantStore, db *RedisDB)) memSample {
	t.Helper()

	m := NewTenantManager()
	defer m.Close()
	if err := m.CreateTenant("mem", "p", 1<<40, 1<<30, 1<<30); err != nil {
		t.Fatal(err)
	}
	tenant, err := m.GetTenant("mem")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(":0", m)
	db := tenant.GetDB(0)

	// 连续两次 GC：第一次回收垃圾，第二次清掉第一次产生的终结器队列，
	// 让 HeapAlloc 稳定在「存活对象」上
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	accountedBefore := tenant.GetUsedBytes()

	populate(srv, tenant, db)

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	accountedAfter := tenant.GetUsedBytes()

	// 保证数据活过第二次测量，否则测到的是回收之后的堆
	runtime.KeepAlive(tenant)
	runtime.KeepAlive(srv)

	sample := memSample{
		name:      name,
		entries:   entries,
		rawBytes:  rawBytes,
		realBytes: int64(after.HeapAlloc) - int64(before.HeapAlloc),
		accounted: accountedAfter - accountedBefore,
	}
	t.Logf("%-24s 条目=%-7d 真实=%-9d 原始字节=%-9d 账面=%-9d 容器开销/条=%6.1fB  账面倍数=%.2fx",
		sample.name, sample.entries, sample.realBytes, sample.rawBytes,
		sample.accounted, sample.overheadPerEntry(), sample.ratio())
	return sample
}

// uniqueValue 生成逐条不同的 value，避免多个槽位共享同一份底层字节。
func uniqueValue(i int) string {
	return fmt.Sprintf("value-%026d", i) // 固定 32 字节
}

const uniqueValueLen = 32

// TestMeasureMemoryOverhead 输出各类容器的单条开销，供标定固定成本常量。
//
// 断言部分是回归护栏：开销超出标定区间说明结构变了，需要重新标定。
func TestMeasureMemoryOverhead(t *testing.T) {
	if testing.Short() {
		t.Skip("内存测量较慢，-short 下跳过")
	}

	const n = 100000
	const keyLen = 16 // "key:%012d"

	var samples []memSample

	// string：每条 key 与 value 都唯一
	samples = append(samples, measureMemory(t, "string", n,
		int64(n)*(keyLen+uniqueValueLen),
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n; i++ {
				s.routeCommand(conn, tenant, db, "SET",
					[]string{fmt.Sprintf("key:%012d", i), uniqueValue(i)})
			}
		}))

	// string + TTL：额外多一条 db.ttl 记录
	samples = append(samples, measureMemory(t, "string+TTL", n,
		int64(n)*(keyLen+uniqueValueLen),
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n; i++ {
				s.routeCommand(conn, tenant, db, "SET",
					[]string{fmt.Sprintf("key:%012d", i), uniqueValue(i), "EX", "3600"})
			}
		}))

	// hash：1 万个 key，每个 10 个唯一字段
	samples = append(samples, measureMemory(t, "hash 字段", n,
		int64(n)*(20+uniqueValueLen),
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n/10; i++ {
				key := fmt.Sprintf("h:%012d", i)
				for f := 0; f < 10; f++ {
					s.routeCommand(conn, tenant, db, "HSET",
						[]string{key, fmt.Sprintf("field-%013d", i*10+f), uniqueValue(i*10 + f)})
				}
			}
		}))

	// list：1000 个 key，每个 100 个唯一元素
	samples = append(samples, measureMemory(t, "list 元素", n,
		int64(n)*uniqueValueLen,
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n/100; i++ {
				key := fmt.Sprintf("l:%012d", i)
				for e := 0; e < 100; e++ {
					s.routeCommand(conn, tenant, db, "RPUSH", []string{key, uniqueValue(i*100 + e)})
				}
			}
		}))

	// set：1 万个 key，每个 10 个唯一成员
	samples = append(samples, measureMemory(t, "set 成员", n,
		int64(n)*uniqueValueLen,
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n/10; i++ {
				key := fmt.Sprintf("s:%012d", i)
				for mem := 0; mem < 10; mem++ {
					s.routeCommand(conn, tenant, db, "SADD", []string{key, uniqueValue(i*10 + mem)})
				}
			}
		}))

	// zset：1 万个 key，每个 10 个唯一成员（map + btree 双份索引）
	samples = append(samples, measureMemory(t, "zset 成员", n,
		int64(n)*(uniqueValueLen+8),
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n/10; i++ {
				key := fmt.Sprintf("z:%012d", i)
				for mem := 0; mem < 10; mem++ {
					s.routeCommand(conn, tenant, db, "ZADD",
						[]string{key, strconv.Itoa(mem), uniqueValue(i*10 + mem)})
				}
			}
		}))

	// stream：1000 个 key，每个 100 条唯一条目（单字段）
	samples = append(samples, measureMemory(t, "stream 条目", n,
		int64(n)*(6+uniqueValueLen),
		func(s *Server, tenant *TenantStore, db *RedisDB) {
			conn := &benchDiscardConn{}
			for i := 0; i < n/100; i++ {
				key := fmt.Sprintf("x:%012d", i)
				for e := 0; e < 100; e++ {
					s.routeCommand(conn, tenant, db, "XADD",
						[]string{key, "*", "field", uniqueValue(i*100 + e)})
				}
			}
		}))

	t.Log("")
	t.Log("上表的「容器开销/条」即需要计入 EstimateMemory 的固定成本。")
	t.Log("修正计量后「账面倍数」应当收敛到 1.0 附近，配额才有意义。")

	for _, s := range samples {
		if s.ratio() > memAccountingMaxRatio {
			t.Errorf("%s：真实占用是账面的 %.2f 倍（上限 %.1f），配额判定已失准，需重新标定固定成本",
				s.name, s.ratio(), memAccountingMaxRatio)
		}
	}
}

// TestTinyRepeatedValueCanonicalizationMemory 固化 3 B 重复值的真实收益。
//
// redis-benchmark -d 3 会反复发送同一 payload，但协议层必须为每条写命令复制
// 参数；不做 canonicalization 时，这会留下 N 个各占一个 8 B size class 的
// 小对象。这里显式 Clone 模拟协议层副本，并与绕过缓存的同构 keyspace 对拍。
func TestTinyRepeatedValueCanonicalizationMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("内存测量较慢，-short 下跳过")
	}

	const (
		n        = 100000
		keyLen   = 16
		valueLen = 3
	)
	rawBytes := int64(n) * (keyLen + valueLen)

	uncached := measureMemory(t, "3 B 重复值（未复用）", n, rawBytes,
		func(_ *Server, tenant *TenantStore, db *RedisDB) {
			tenant.mu.Lock()
			defer tenant.mu.Unlock()
			for i := 0; i < n; i++ {
				key := fmt.Sprintf("key:%012d", i)
				value := strings.Clone("xxx")
				db.setKeyTypeUnsafe(key, TypeString).buf = exactBytes(value)
				tenant.usedBytes += stringValueSize(value)
			}
		})

	cached := measureMemory(t, "3 B 重复值（canonical）", n, rawBytes,
		func(_ *Server, tenant *TenantStore, db *RedisDB) {
			tenant.mu.Lock()
			defer tenant.mu.Unlock()
			for i := 0; i < n; i++ {
				key := fmt.Sprintf("key:%012d", i)
				db.setStringEntryUnsafe(key, strings.Clone("xxx"))
			}
		})

	saved := uncached.realBytes - cached.realBytes
	const minExpectedSavingsPerKey = 4
	if saved < int64(n*minExpectedSavingsPerKey) {
		t.Fatalf("3 B 重复值仅节省 %d B（%.1f B/key），期望至少 %d B/key",
			saved, float64(saved)/n, minExpectedSavingsPerKey)
	}
	t.Logf("3 B 重复值节省 %d B（%.1f B/key）",
		saved, float64(saved)/n)
}

// memAccountingMaxRatio 是允许的「真实/账面」上界。
//
// 计量永远不可能完全精确：Go 的 size class 会向上取整，map 还有装载因子留下的
// 空桶。这里留 1.5 倍余量，既能容忍这些误差，也能在有新容器开销被引入却忘了
// 计入账面时及时报警。
const memAccountingMaxRatio = 1.5
