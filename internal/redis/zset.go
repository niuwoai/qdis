package redis

import (
	"math"
	"strconv"
	"strings"

	"github.com/tidwall/btree"
)

// ZMember 是有序集合中的一个成员及其分值。
type ZMember struct {
	Member string
	Score  float64
}

// SortedSet 有序集合。
//
// 此前它就是一个 map[string]float64，ZRANGE 每次都要把全部成员取出来重新排序：
// 10 万成员取 top1 实测 33 毫秒，而且全程占着租户读锁，整个租户跟着卡住。
//
// 现在用两份索引：
//
//   - dict 提供 O(1) 的「成员 → 分值」查询
//   - tree 按 (分值, 成员) 排序，提供 O(log N) 的排名定位与范围遍历
//
// 两者必须同时更新，任何修改都只经由本文件的方法进行。
type SortedSet struct {
	dict map[string]float64
	tree *btree.BTree
}

// zless 定义有序集合的排序：先按分值，分值相同按成员字典序，与 Redis 一致。
func zless(a, b interface{}) bool {
	x, y := a.(ZMember), b.(ZMember)
	if x.Score != y.Score {
		return x.Score < y.Score
	}
	return x.Member < y.Member
}

// NewSortedSet 创建空的有序集合。
func NewSortedSet() *SortedSet {
	return &SortedSet{
		dict: make(map[string]float64),
		// 树只在持有租户锁时被访问，不需要它自己再加一层锁
		tree: btree.NewNonConcurrent(zless),
	}
}

// Len 返回成员数量。
func (z *SortedSet) Len() int {
	if z == nil {
		return 0
	}
	return len(z.dict)
}

// Score 返回成员的分值。
func (z *SortedSet) Score(member string) (float64, bool) {
	if z == nil {
		return 0, false
	}
	score, ok := z.dict[member]
	return score, ok
}

// Add 写入成员，返回是否是新增（用于 ZADD 的返回值）。
func (z *SortedSet) Add(member string, score float64) bool {
	if old, exists := z.dict[member]; exists {
		if old == score {
			return false
		}
		// 分值变了就要换位置：树的排序键包含分值，必须先删旧节点
		z.tree.Delete(ZMember{Member: member, Score: old})
		z.dict[member] = score
		z.tree.Set(ZMember{Member: member, Score: score})
		return false
	}
	z.dict[member] = score
	z.tree.Set(ZMember{Member: member, Score: score})
	return true
}

// Remove 删除成员，返回是否真的删掉了。
func (z *SortedSet) Remove(member string) bool {
	score, exists := z.dict[member]
	if !exists {
		return false
	}
	delete(z.dict, member)
	z.tree.Delete(ZMember{Member: member, Score: score})
	return true
}

// Rank 返回成员的排名（0 起）。reverse 为真时按分值从高到低计算。
//
// btree 提供按下标取值但没有反向的「取下标」，这里用下标二分：
// 每次比较走一次 GetAt(O(log N))，整体 O(log²N)，百万成员也只有几百次比较。
func (z *SortedSet) Rank(member string, reverse bool) (int, bool) {
	score, exists := z.dict[member]
	if !exists {
		return 0, false
	}
	target := ZMember{Member: member, Score: score}

	lo, hi := 0, z.tree.Len()-1
	for lo <= hi {
		mid := (lo + hi) / 2
		item := z.tree.GetAt(mid).(ZMember)
		switch {
		case item == target:
			if reverse {
				return z.tree.Len() - 1 - mid, true
			}
			return mid, true
		case zless(item, target):
			lo = mid + 1
		default:
			hi = mid - 1
		}
	}
	return 0, false
}

// RangeByRank 按排名区间取成员，start/stop 均为闭区间且已归一化到 [0, Len)。
func (z *SortedSet) RangeByRank(start, stop int, reverse bool) []ZMember {
	if z == nil || start > stop || start < 0 || start >= z.tree.Len() {
		return nil
	}
	if stop >= z.tree.Len() {
		stop = z.tree.Len() - 1
	}

	out := make([]ZMember, 0, stop-start+1)
	if reverse {
		// 倒序第 start 名 == 正序第 Len-1-start 名
		pivot := z.tree.GetAt(z.tree.Len() - 1 - start)
		z.tree.Descend(pivot, func(item interface{}) bool {
			out = append(out, item.(ZMember))
			return len(out) < stop-start+1
		})
		return out
	}
	pivot := z.tree.GetAt(start)
	z.tree.Ascend(pivot, func(item interface{}) bool {
		out = append(out, item.(ZMember))
		return len(out) < stop-start+1
	})
	return out
}

// RangeByScore 按分值区间取成员。offset/count 用于 LIMIT，count < 0 表示不限。
func (z *SortedSet) RangeByScore(min, max scoreBound, offset, count int, reverse bool) []ZMember {
	if z == nil || z.tree.Len() == 0 {
		return nil
	}

	var out []ZMember
	skipped := 0
	collect := func(item interface{}) bool {
		m := item.(ZMember)
		// 「还没进入区间」和「已经越过区间」必须区分开：前者要继续走，
		// 后者才能停。开区间的端点会让遍历恰好从区间外的那个分值开始，
		// 混为一谈会导致 (3 这类下界一个成员都取不到。
		if reverse {
			if !max.acceptsHigh(m.Score) {
				return true // 尚未进入区间
			}
			if !min.acceptsLow(m.Score) {
				return false // 已越过区间
			}
		} else {
			if !min.acceptsLow(m.Score) {
				return true // 尚未进入区间
			}
			if !max.acceptsHigh(m.Score) {
				return false // 已越过区间
			}
		}
		if skipped < offset {
			skipped++
			return true
		}
		out = append(out, m)
		return count < 0 || len(out) < count
	}

	if reverse {
		// 从上界一侧倒着走。pivot 的分值取 max 的下一个浮点数，
		// 这样所有「分值恰好等于 max」的成员都严格小于 pivot、不会被跳过；
		// 用一个「足够大的成员名」当哨兵是不可靠的，成员可以是任意字节串。
		var pivot interface{}
		if !math.IsInf(max.value, 1) {
			pivot = ZMember{Score: math.Nextafter(max.value, math.Inf(1)), Member: ""}
		}
		z.tree.Descend(pivot, collect)
		return out
	}
	z.tree.Ascend(ZMember{Score: min.value, Member: ""}, collect)
	return out
}

// CountInScoreRange 统计分值落在区间内的成员数量。
func (z *SortedSet) CountInScoreRange(min, max scoreBound) int {
	if z == nil {
		return 0
	}
	n := 0
	z.tree.Ascend(ZMember{Score: min.value, Member: ""}, func(item interface{}) bool {
		m := item.(ZMember)
		if !min.acceptsLow(m.Score) {
			return true // 尚未进入区间（开区间下界会命中这里）
		}
		if !max.acceptsHigh(m.Score) {
			return false // 已越过区间
		}
		n++
		return true
	})
	return n
}

// Each 按分值升序遍历全部成员，供持久化与内存估算使用。
func (z *SortedSet) Each(fn func(member string, score float64) bool) {
	if z == nil {
		return
	}
	z.tree.Ascend(nil, func(item interface{}) bool {
		m := item.(ZMember)
		return fn(m.Member, m.Score)
	})
}

// ToMap 导出成 map，供 JSON 持久化使用。
func (z *SortedSet) ToMap() map[string]float64 {
	if z == nil {
		return map[string]float64{}
	}
	out := make(map[string]float64, len(z.dict))
	for member, score := range z.dict {
		out[member] = score
	}
	return out
}

// SortedSetFromMap 由 map 还原有序集合，供持久化恢复使用。
func SortedSetFromMap(m map[string]float64) *SortedSet {
	z := NewSortedSet()
	for member, score := range m {
		z.Add(member, score)
	}
	return z
}

// scoreBound 表示 ZRANGEBYSCORE 的一个区间端点，支持开区间与 ±inf。
type scoreBound struct {
	value     float64
	exclusive bool
}

// acceptsLow 判断分值是否满足「不低于本下界」。
func (b scoreBound) acceptsLow(score float64) bool {
	if b.exclusive {
		return score > b.value
	}
	return score >= b.value
}

// acceptsHigh 判断分值是否满足「不高于本上界」。
func (b scoreBound) acceptsHigh(score float64) bool {
	if b.exclusive {
		return score < b.value
	}
	return score <= b.value
}

// parseScoreBound 解析 ZRANGEBYSCORE 的端点：
// 支持 "1.5"、"(1.5"（开区间）、"-inf"、"+inf"。
func parseScoreBound(s string) (scoreBound, bool) {
	b := scoreBound{}
	if strings.HasPrefix(s, "(") {
		b.exclusive = true
		s = s[1:]
	}
	switch strings.ToLower(s) {
	case "-inf":
		b.value = math.Inf(-1)
		b.exclusive = false
		return b, true
	case "+inf", "inf":
		b.value = math.Inf(1)
		b.exclusive = false
		return b, true
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return b, false
	}
	b.value = v
	return b, true
}

// formatScore 按 Redis 的方式输出分值：整数不带小数点，其余用最短表示。
func formatScore(score float64) string {
	if math.IsInf(score, 1) {
		return "inf"
	}
	if math.IsInf(score, -1) {
		return "-inf"
	}
	// -1 精度输出能精确往返的最短表示，避免 0.1 被打成 0.10000000000000001
	return strconv.FormatFloat(score, 'g', -1, 64)
}
