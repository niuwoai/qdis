package redis

// 内存计量的统一口径。
//
// usedBytes 是租户配额与淘汰策略的判定依据，因此它必须尽量贴近**进程真实的
// 堆占用**，而不只是 key 与 value 的字节数之和。下面这些常量由
// TestMeasureMemoryOverhead 用 runtime.ReadMemStats 实测标定（Apple M2 / Go 1.26，
// 10 万条量级），扣除原始字节后得到的单条容器开销：
//
//	string         93.9 B/key      → keyOverheadBytes
//	string+TTL     128.8 B/key      → 额外约 35 B，见 ttlOverheadBytes
//	hash 字段      83.0 B/field     → 含每 10 个字段摊薄的一份 key 开销
//	list 元素      24.9 B/element   → 含每 100 个元素摊薄的一份 key 开销
//	set 成员       63.0 B/member    → 含每 10 个成员摊薄的一份 key 开销
//	zset 成员     123.8 B/member    → map 与 btree 双份索引
//	stream 条目    89.6 B/entry     → 字段是扁平切片，不再是 map
//
// key 开销主要来自 entries map、独立 entry 对象与 order 索引。entry 的类型
// 与 order 下标已压入 meta，过期时刻移入原有 TTL 索引；结构体从最初的 80
// 字节依次降到 64、48 字节。order 也由 16 B/string 槽压成约 9 B 的
// pointer+uint8 length，长 key 才使用稀疏长度表。TestEntryMetadataStaysCompact
// 会阻止 entry 再次跨档。
//
// 重新标定的时机：改动 RedisDB 的容器结构、或升级 Go 导致 map 实现变化时，
// 跑 TestMeasureMemoryOverhead 看新的实测值。该用例会在偏差超过 1.5 倍时失败。
//
// 这些数字不追求逐字节精确——那既做不到（size class、map 装载因子）也没必要。
// 目标是让「上限 64 MB」对应的真实占用落在同一个数量级，而不是差 3 倍以上。
const (
	// keyOverheadBytes 是每个 key 在各索引容器中的固定成本，不含 key 本身的字节
	keyOverheadBytes = 96
	// longOrderKeyOverheadBytes 是长度超过 254 B 后稀疏长度表的摊销成本。
	// 常见短 key 不支付这笔费用；32 B 也覆盖了 side map 的低装载率与桶头。
	longOrderKeyOverheadBytes = 32
	// ttlOverheadBytes 是 db.ttl 中一条过期记录的成本
	ttlOverheadBytes = 40
	// 集合从只有字典改为另带顺序表和反向位置表。按 64 位 string 槽及
	// 位置表的摊销开销补足原估算；名字的 backing 与字典复用，不另计字节。
	scanMemberOverheadBytes = 32
	// hashFieldOverheadBytes 是 hash 中一个字段的成本，不含字段名与值的字节
	hashFieldOverheadBytes = 72 + scanMemberOverheadBytes
	// listElementOverheadBytes 是列表中一个元素的成本（环形缓冲的一个槽位）
	listElementOverheadBytes = 24
	// setMemberOverheadBytes 是集合中一个成员的成本
	setMemberOverheadBytes = 56
	// zsetMemberOverheadBytes 是有序集合中一个成员的成本，含 btree 索引那一份
	zsetMemberOverheadBytes = 112 + scanMemberOverheadBytes
	// streamEntryOverheadBytes 是 Stream 中一个条目的成本。
	// 字段从 map[string]string 改成扁平的 []string 后这个数大幅下降——
	// 原来的 384 里绝大部分是那个 map 的桶开销。按 TestMeasureMemoryOverhead
	// 实测的每条 ~90B 标定。
	streamEntryOverheadBytes = 80
	// 消费组包含游标、消费者表和组级 PEL。
	streamGroupOverheadBytes = 80
	// 待确认记录同时出现在组和消费者的索引中，预留两份有序索引成本。
	streamPendingOverheadBytes = 120 + 2*32
	// streamConsumerOverheadBytes 是一个消费者自身的固定成本
	streamConsumerOverheadBytes = 200
	// scoreBytes 是有序集合分值（float64）占用的字节
	scoreBytes = 8
)

// 下面这些函数是计量的唯一入口。所有增量计算与整体估算都必须经由它们，
// 否则「新增时算的量」与「删除时退的量」会对不上，账面持续漂移。
// TestMemoryAccountingReturnsToZero 与 TestMemoryAccountingRandomOpsReturnToZero
// 专门盯这件事。

// keyBaseSize 是一个 key 的固有成本（不含值）。
func keyBaseSize(key string) int64 {
	size := int64(len(key)) + keyOverheadBytes
	if len(key) > compactOrderMaxKeyLen {
		size += longOrderKeyOverheadBytes
	}
	return size
}

// stringValueSize 是 string 类型值的成本。
func stringValueSize(value string) int64 {
	return int64(len(value))
}

// stringBufSize 按 cap 计量 string 的存储成本。
//
// 用 cap 而不是 len：APPEND 走 Go 的 append，容量是倍增的，真实占用可能是
// 长度的两倍。只记 len 的话，反复追加的租户能悄悄突破配额。
// 非 APPEND 的写入都按精确大小分配，cap 等于 len，口径与改造前一致。
func stringBufSize(buf []byte) int64 {
	return int64(cap(buf))
}

// hashFieldSize 是 hash 中一个字段的成本。
func hashFieldSize(field, value string) int64 {
	return int64(len(field)+len(value)) + hashFieldOverheadBytes
}

// listElementSize 是列表中一个元素的成本。
func listElementSize(value string) int64 {
	return int64(len(value)) + listElementOverheadBytes
}

// setMemberSize 是集合中一个成员的成本。
func setMemberSize(member string) int64 {
	return int64(len(member)) + setMemberOverheadBytes
}

// zsetMemberSize 是有序集合中一个成员的成本（含分值）。
func zsetMemberSize(member string) int64 {
	return int64(len(member)) + scoreBytes + zsetMemberOverheadBytes
}

// streamFlatEntrySize 按扁平字段切片计算条目成本。
//
// ID 的字节数按位数算而不是 id.String()：这个函数在 XADD 的写路径上，
// 为了量一下长度就分配一个字符串是白花的开销。
func streamFlatEntrySize(id StreamID, fields []string) int64 {
	size := streamIDLen(id) + streamEntryOverheadBytes
	for _, f := range fields {
		size += int64(len(f))
	}
	return size
}

// streamIDLen 是 ID 字符串形式的字节数（"ms-seq"）。
func streamIDLen(id StreamID) int64 {
	return int64(decimalLen(id.Ms)) + 1 + int64(decimalLen(id.Seq))
}

func decimalLen(v uint64) int {
	n := 1
	for v >= 10 {
		v /= 10
		n++
	}
	return n
}

func streamGroupBaseSize(name string) int64 {
	return int64(len(name)) + streamGroupOverheadBytes
}

func streamConsumerSize(name string) int64 {
	return int64(len(name)) + streamConsumerOverheadBytes
}

func streamPendingSize(count int) int64 {
	return int64(count) * streamPendingOverheadBytes
}

// streamGroupSize 与命令增量计量共用同一口径，整组删除与快照恢复时使用。
func streamGroupSize(g *StreamGroup) int64 {
	size := streamGroupBaseSize(g.Name) + streamPendingSize(len(g.Pending))
	for name := range g.Consumers {
		size += streamConsumerSize(name)
	}
	return size
}

// listTotalSize 是整个列表的成本（不含 key 本身）。
func listTotalSize(list *List) int64 {
	var size int64
	list.Each(func(value string) bool {
		size += listElementSize(value)
		return true
	})
	return size
}

// hashTotalSize 是整个 hash 的成本（不含 key 本身）。
func hashTotalSize(hash map[string]string) int64 {
	var size int64
	for field, value := range hash {
		size += hashFieldSize(field, value)
	}
	return size
}

// 小集合的字典没有值，原有单成员估算已能容纳顺序槽。超过线性定位上限
// 后为反向位置表按增量计费，避免在阈值上一次收取整表的创建成本。
func setScanOverhead(count int) int64 {
	return int64(max(0, count-linearScanIndexLimit)) * scanMemberOverheadBytes
}

// setTotalSize 是整个集合的成本（不含 key 本身）。
func setTotalSize(set map[string]struct{}) int64 {
	size := setScanOverhead(len(set))
	for member := range set {
		size += setMemberSize(member)
	}
	return size
}

// zsetTotalSize 是整个有序集合的成本（不含 key 本身）。
func zsetTotalSize(zset *SortedSet) int64 {
	var size int64
	zset.Each(func(member string, _ float64) bool {
		size += zsetMemberSize(member)
		return true
	})
	return size
}

// streamTotalSize 是整个 Stream 的成本（不含 key 本身）。
func streamTotalSize(stream *Stream) int64 {
	var size int64
	for _, entry := range stream.Entries {
		size += streamFlatEntrySize(entry.ID, entry.Fields)
	}
	for _, g := range stream.Groups {
		size += streamGroupSize(g)
	}
	return size
}
