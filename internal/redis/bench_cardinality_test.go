package redis

import (
	"strconv"
	"testing"
)

const cardinalityBenchSize = 100_000

func newCardinalityBenchDB(b *testing.B, sizes ...int) (*RedisDB, []string) {
	b.Helper()
	_, _, db := benchServer(b)
	keys := make([]string, len(sizes))
	for i, size := range sizes {
		key := "set:" + strconv.Itoa(i)
		keys[i] = key
		set := make(map[string]struct{}, size)
		for member := 0; member < size; member++ {
			set["member:"+strconv.Itoa(member)] = struct{}{}
		}
		db.setKeyTypeUnsafe(key, TypeSet).setObject(set)
	}
	return db, keys
}

// 旧实现是 SINTERCARD 在优化前走的路径：先物化完整交集，再取 len。
func BenchmarkSInterCardMaterializedFull(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, errMsg := db.setAlgebra(0, keys)
		if errMsg != "" || len(result) != cardinalityBenchSize {
			b.Fatalf("结果异常：len=%d err=%q", len(result), errMsg)
		}
	}
}

func BenchmarkSInterCardCountOnlyFull(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count, errMsg := db.interCard(keys, 0)
		if errMsg != "" || count != cardinalityBenchSize {
			b.Fatalf("结果异常：count=%d err=%q", count, errMsg)
		}
	}
}

func BenchmarkSInterCardMaterializedLimit10(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, errMsg := db.setAlgebra(0, keys)
		if errMsg != "" || min(len(result), 10) != 10 {
			b.Fatalf("结果异常：len=%d err=%q", len(result), errMsg)
		}
	}
}

func BenchmarkSInterCardCountOnlyLimit10(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count, errMsg := db.interCard(keys, 10)
		if errMsg != "" || count != 10 {
			b.Fatalf("结果异常：count=%d err=%q", count, errMsg)
		}
	}
}

func BenchmarkSInterCardMaterializedSmallestLast(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		100,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, errMsg := db.setAlgebra(0, keys)
		if errMsg != "" || len(result) != 100 {
			b.Fatalf("结果异常：len=%d err=%q", len(result), errMsg)
		}
	}
}

func BenchmarkSInterCardCountOnlySmallestLast(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		100,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count, errMsg := db.interCard(keys, 0)
		if errMsg != "" || count != 100 {
			b.Fatalf("结果异常：count=%d err=%q", count, errMsg)
		}
	}
}

// ZINTERCARD 的旧路径还会把每个 set/zset 转成 map[string]float64，
// 然后再物化交集，因此单独保留基准盯住这条回归。
func BenchmarkZInterCardMaterializedLimit10(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	spec := zsetOpSpec{
		keys:      keys,
		weights:   []float64{1, 1, 1},
		aggregate: aggSum,
		limit:     10,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, errMsg := zsetAlgebra(db, zsetOpInter, spec)
		if errMsg != "" || min(len(result), spec.limit) != spec.limit {
			b.Fatalf("结果异常：len=%d err=%q", len(result), errMsg)
		}
	}
}

func BenchmarkZInterCardCountOnlyLimit10(b *testing.B) {
	db, keys := newCardinalityBenchDB(
		b,
		cardinalityBenchSize,
		cardinalityBenchSize,
		cardinalityBenchSize,
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count, errMsg := db.zinterCard(keys, 10)
		if errMsg != "" || count != 10 {
			b.Fatalf("结果异常：count=%d err=%q", count, errMsg)
		}
	}
}
