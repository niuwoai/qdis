package redis

// 内存计量的统一口径。
//
// usedBytes 是租户配额与淘汰策略的判定依据，因此它必须尽量贴近**进程真实的
// 堆占用**，而不只是 key 与 value 的字节数之和。下面这些常量由
// TestMeasureMemoryOverhead 用 runtime.ReadMemStats 实测标定（Apple M2 / Go 1.25，
// 10 万条量级），扣除原始字节后得到的单条容器开销：
//
//	string        163.3 B/key      → keyOverheadBytes
//	string+TTL    226.1 B/key      → 额外 62.8 B，见 ttlOverheadBytes
//	hash 字段      89.6 B/field     → 扣掉摊薄的 key 开销后约 73 B
//	list 元素      25.8 B/element   → 扣掉摊薄后约 24 B
//	set 成员       69.5 B/member    → 扣掉摊薄后约 53 B
//	zset 成员     130.3 B/member    → 扣掉摊薄后约 114 B（map 与 btree 双份索引）
//	stream 条目    89.8 B/entry     → 扣掉摊薄后约 80 B（字段是扁平切片，不再是 map）
//
// 开销之所以这么高：一个 key 会同时被 db.keys、db.stringKeys、db.orderPos
// 三个 map 和 db.order、db.lruClock 两个切片引用，每处都要付 map 桶、
// string header（16 字节）以及 size class 向上取整的代价。
//
// 重新标定的时机：改动 RedisDB 的容器结构、或升级 Go 导致 map 实现变化时，
// 跑 TestMeasureMemoryOverhead 看新的实测值。该用例会在偏差超过 1.5 倍时失败。
//
// 这些数字不追求逐字节精确——那既做不到（size class、map 装载因子）也没必要。
// 目标是让「上限 64 MB」对应的真实占用落在同一个数量级，而不是差 3 倍以上。
const (
	// keyOverheadBytes 是每个 key 在各索引容器中的固定成本，不含 key 本身的字节
	keyOverheadBytes = 160
	// ttlOverheadBytes 是 db.ttl 中一条过期记录的成本
	ttlOverheadBytes = 64
	// hashFieldOverheadBytes 是 hash 中一个字段的成本，不含字段名与值的字节
	hashFieldOverheadBytes = 72
	// listElementOverheadBytes 是列表中一个元素的成本（环形缓冲的一个槽位）
	listElementOverheadBytes = 24
	// setMemberOverheadBytes 是集合中一个成员的成本
	setMemberOverheadBytes = 56
	// zsetMemberOverheadBytes 是有序集合中一个成员的成本，含 btree 索引那一份
	zsetMemberOverheadBytes = 112
	// streamEntryOverheadBytes 是 Stream 中一个条目的成本。
	// 字段从 map[string]string 改成扁平的 []string 后这个数大幅下降——
	// 原来的 384 里绝大部分是那个 map 的桶开销。按 TestMeasureMemoryOverhead
	// 实测的每条 ~90B 标定。
	streamEntryOverheadBytes = 80
	// streamPendingOverheadBytes 是 PEL 中一条待确认记录的成本。
	// 消费组必须计量：一个长期不 ACK 的消费者会让 PEL 一直涨，
	// 不算进配额的话租户内存会被悄悄突破。
	streamPendingOverheadBytes = 120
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
	return int64(len(key)) + keyOverheadBytes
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

// streamGroupSize 是消费组状态的成本：PEL 条目与消费者各自的固定开销。
// 消费组能把内存吃掉不少——一个长期不 ACK 的消费者会让 PEL 一直涨，
// 不计量的话租户配额会被悄悄突破。
func streamGroupSize(g *StreamGroup) int64 {
	size := int64(len(g.Name)) + streamEntryOverheadBytes
	size += int64(len(g.Pending)) * streamPendingOverheadBytes
	for name := range g.Consumers {
		size += int64(len(name)) + streamConsumerOverheadBytes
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

// setTotalSize 是整个集合的成本（不含 key 本身）。
func setTotalSize(set map[string]struct{}) int64 {
	var size int64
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
