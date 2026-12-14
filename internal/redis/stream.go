package redis

import (
	"sort"
	"strconv"
	"strings"

	"github.com/tidwall/btree"
)

// Stream 的存储模型。
//
// 两处与最初的实现不同，都是正确性问题而不是风格问题：
//
//  1. 字段用扁平的 []string（field/value 交替）而不是 map[string]string。
//     Go 的 map 迭代顺序是随机的，此前同一条记录连续 XRANGE 六次会出现三种
//     字段顺序——真实 Redis 保持插入顺序，按位置取字段的客户端会直接读错数据。
//  2. ID 用结构体而不是字符串。ID 要被频繁比较（范围查询、PEL 检索、组游标），
//     而 "10-0" 与 "9-0" 的字典序和数值序恰好相反，按字符串比是静默错。
//
// 消费组的状态（游标、PEL、消费者）挂在 Stream 上，随 key 一起被 TTL、
// 淘汰、持久化与复制处理，不需要额外的生命周期管理。

// StreamID 是流条目的标识：毫秒时间戳 + 同毫秒内的序号。
type StreamID struct {
	Ms  uint64
	Seq uint64
}

func (id StreamID) String() string {
	return strconv.FormatUint(id.Ms, 10) + "-" + strconv.FormatUint(id.Seq, 10)
}

// Compare 返回 -1/0/1。
func (id StreamID) Compare(other StreamID) int {
	switch {
	case id.Ms != other.Ms:
		if id.Ms < other.Ms {
			return -1
		}
		return 1
	case id.Seq != other.Seq:
		if id.Seq < other.Seq {
			return -1
		}
		return 1
	}
	return 0
}

func (id StreamID) Less(other StreamID) bool   { return id.Compare(other) < 0 }
func (id StreamID) LessEq(other StreamID) bool { return id.Compare(other) <= 0 }
func (id StreamID) IsZero() bool               { return id.Ms == 0 && id.Seq == 0 }

// Next 返回紧邻其后的 ID，用于把闭区间转成开区间。
func (id StreamID) Next() StreamID {
	if id.Seq == ^uint64(0) {
		return StreamID{Ms: id.Ms + 1, Seq: 0}
	}
	return StreamID{Ms: id.Ms, Seq: id.Seq + 1}
}

// Prev 返回紧邻其前的 ID。
func (id StreamID) Prev() StreamID {
	if id.Seq == 0 {
		if id.Ms == 0 {
			return id
		}
		return StreamID{Ms: id.Ms - 1, Seq: ^uint64(0)}
	}
	return StreamID{Ms: id.Ms, Seq: id.Seq - 1}
}

var maxStreamID = StreamID{Ms: ^uint64(0), Seq: ^uint64(0)}

// parseStreamIDWithDefault 解析 "ms" 或 "ms-seq"。
// 省略序号时用 defaultSeq 补齐——XRANGE 的起点补 0、终点补最大值，
// 这样 "5" 才能表示整个第 5 毫秒。
func parseStreamIDWithDefault(s string, defaultSeq uint64) (StreamID, bool) {
	if s == "" {
		return StreamID{}, false
	}
	msPart, seqPart, hasSeq := strings.Cut(s, "-")
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return StreamID{}, false
	}
	if !hasSeq {
		return StreamID{Ms: ms, Seq: defaultSeq}, true
	}
	seq, err := strconv.ParseUint(seqPart, 10, 64)
	if err != nil {
		return StreamID{}, false
	}
	return StreamID{Ms: ms, Seq: seq}, true
}

// parseExactStreamID 解析必须完整给出的 ID（XACK / XCLAIM 等）。
func parseExactStreamID(s string) (StreamID, bool) {
	return parseStreamIDWithDefault(s, 0)
}

// ParseStreamID 供持久化层还原 ID。
func ParseStreamID(s string) (StreamID, bool) {
	if s == "" {
		return StreamID{}, false
	}
	return parseStreamIDWithDefault(s, 0)
}

// StreamEntry 是一条流记录。Fields 是 field/value 交替的扁平切片，保序。
type StreamEntry struct {
	ID     StreamID
	Fields []string
}

// StreamPending 是 PEL（Pending Entries List）中的一条待确认记录。
type StreamPending struct {
	ID            StreamID
	Consumer      string
	DeliveryTime  int64 // Unix 毫秒
	DeliveryCount int64
}

// StreamConsumer 是消费组内的一个消费者。
type StreamConsumer struct {
	Name       string
	SeenTime   int64 // 最后一次与服务器交互的时刻
	ActiveTime int64 // 最后一次真的取到记录的时刻
	Pending    map[StreamID]struct{}
	ordered    *btree.BTree
}

// StreamGroup 是一个消费组。
type StreamGroup struct {
	Name string
	// LastDelivered 是组游标：XREADGROUP 用 ">" 时从这里往后取
	LastDelivered StreamID
	EntriesRead   int64
	// EntriesReadValid 区分「读过 0 条」与「读了多少条不可知」。
	// 刚创建、还没消费过的组，Redis 的 XINFO GROUPS 在 entries-read 位置
	// 返回 nil 而不是 0——用一个布尔位表达，比拿 -1 当哨兵清楚。
	EntriesReadValid bool
	Pending          map[StreamID]*StreamPending
	Consumers        map[string]*StreamConsumer
	ordered          *btree.BTree
}

// Stream 是一条流的全部状态。
type Stream struct {
	Entries []StreamEntry
	// LastID 独立于 Entries 记录：XDEL 删掉末条记录后，新记录的 ID
	// 仍必须大于已删除的那条，不能回退
	LastID       StreamID
	MaxDeletedID StreamID
	EntriesAdded uint64
	Groups       map[string]*StreamGroup
}

// searchIndex 返回第一个 ID >= target 的条目下标；没有则返回 len(Entries)。
func (st *Stream) searchIndex(target StreamID) int {
	return sort.Search(len(st.Entries), func(i int) bool {
		return !st.Entries[i].ID.Less(target)
	})
}

// findEntry 按 ID 精确查找。
func (st *Stream) findEntry(id StreamID) (StreamEntry, bool) {
	i := st.searchIndex(id)
	if i < len(st.Entries) && st.Entries[i].ID.Compare(id) == 0 {
		return st.Entries[i], true
	}
	return StreamEntry{}, false
}

// entriesAfter 在持锁期间返回游标后的只读视图，避免复制整批字段和最大 ID 回绕。
func (st *Stream) entriesAfter(cursor StreamID, count int) []StreamEntry {
	first := sort.Search(len(st.Entries), func(i int) bool { return cursor.Less(st.Entries[i].ID) })
	entries := st.Entries[first:]
	if count > 0 && count < len(entries) {
		entries = entries[:count]
	}
	return entries
}

// Range 返回 [start, end] 区间内的条目，count <= 0 表示不限。
func (st *Stream) Range(start, end StreamID, count int) []StreamEntry {
	out := make([]StreamEntry, 0, 8)
	for i := st.searchIndex(start); i < len(st.Entries); i++ {
		if end.Less(st.Entries[i].ID) {
			break
		}
		out = append(out, st.Entries[i])
		if count > 0 && len(out) >= count {
			break
		}
	}
	return out
}

// RevRange 是 Range 的倒序版本。
func (st *Stream) RevRange(start, end StreamID, count int) []StreamEntry {
	out := make([]StreamEntry, 0, 8)
	// 直接找「第一个大于 end 的下标」再退一格。
	// 不能写成 searchIndex(end.Next())：end 为 `+`（全 1）时 Next() 会回绕成
	// 0-0，searchIndex 返回 0、减一得 -1，整个循环一次都不执行——
	// XREVRANGE k + - 会返回空数组。
	first := sort.Search(len(st.Entries), func(i int) bool {
		return end.Less(st.Entries[i].ID)
	})
	for i := first - 1; i >= 0; i-- {
		if st.Entries[i].ID.Less(start) {
			break
		}
		out = append(out, st.Entries[i])
		if count > 0 && len(out) >= count {
			break
		}
	}
	return out
}

// nextAutoID 生成自动 ID。
//
// 必须严格大于 LastID：同毫秒内递增序号，时钟回拨时也沿用上一个毫秒
// 继续递增序号，绝不生成比已有记录小的 ID。
func (st *Stream) nextAutoID(nowMs uint64) StreamID {
	if nowMs > st.LastID.Ms {
		return StreamID{Ms: nowMs, Seq: 0}
	}
	return st.LastID.Next()
}

// group 取出消费组。
func (st *Stream) group(name string) (*StreamGroup, bool) {
	if st.Groups == nil {
		return nil, false
	}
	g, ok := st.Groups[name]
	return g, ok
}

// 有序索引仅在持租户写锁的历史读取和自动认领中按需构建。快照、COPY 只需
// 携带原始映射。其后每次定位游标都可直接查树，无需全量排序 PEL。
func orderedPendingIDs[V any](index **btree.BTree, pending map[StreamID]V) *btree.BTree {
	if *index == nil {
		tree := btree.NewNonConcurrent(func(a, b any) bool { return a.(StreamID).Less(b.(StreamID)) })
		for id := range pending {
			tree.Set(id)
		}
		*index = tree
	}
	return *index
}

func (c *StreamConsumer) forgetPending(id StreamID) {
	delete(c.Pending, id)
	if c.ordered != nil {
		c.ordered.Delete(id)
	}
}

// setPending 同时更新组和消费者的索引。SETID 回退游标后重新投递旧 ID，
// 也应从原消费者名下摘掉，避免删除原消费者时误删新归属的待确认项。
func (g *StreamGroup) setPending(p *StreamPending, c *StreamConsumer) {
	if g.Pending == nil {
		g.Pending = make(map[StreamID]*StreamPending)
	}
	// 多次认领同名消费者时复用已有名称，避免为每条 PEL 长期保留另一份名字。
	p.Consumer = c.Name
	old := g.Pending[p.ID]
	g.Pending[p.ID] = p
	if old != nil {
		if old.Consumer == c.Name {
			return
		}
		if prev := g.Consumers[old.Consumer]; prev != nil {
			prev.forgetPending(p.ID)
		}
	} else if g.ordered != nil {
		g.ordered.Set(p.ID)
	}
	c.Pending[p.ID] = struct{}{}
	if c.ordered != nil {
		c.ordered.Set(p.ID)
	}
}

// removePending 从 PEL 中摘除一条记录，返回是否确实存在。
func (g *StreamGroup) removePending(id StreamID) bool {
	p, ok := g.Pending[id]
	if !ok {
		return false
	}
	delete(g.Pending, id)
	if g.ordered != nil {
		g.ordered.Delete(id)
	}
	if c, has := g.Consumers[p.Consumer]; has {
		c.forgetPending(id)
	}
	return true
}

// SortedPending 返回按 ID 升序排列的 PEL。
// PEL 是 map，不排序的话 XPENDING/XAUTOCLAIM 的输出顺序随机——
// 与字段顺序是同一类问题。
func (g *StreamGroup) SortedPending() []*StreamPending {
	out := make([]*StreamPending, 0, len(g.Pending))
	for _, p := range g.Pending {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Less(out[j].ID) })
	return out
}

// SortedConsumerNames 返回排序后的消费者名，保证 XINFO CONSUMERS 与快照输出稳定。
func (g *StreamGroup) SortedConsumerNames() []string {
	out := make([]string, 0, len(g.Consumers))
	for name := range g.Consumers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// SortedGroupNames 返回排序后的组名，保证 XINFO GROUPS 与快照输出稳定。
func (st *Stream) SortedGroupNames() []string {
	out := make([]string, 0, len(st.Groups))
	for name := range st.Groups {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
