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

// formatScore 按 Redis 的方式输出分值。
//
// Go 的 strconv 没有一档能直接对上 Redis 的输出，三处都不一样：
//
//	整数     Redis 打 "3479099956230698"，%g 打 "3.479099956230698e+15"
//	小数     Redis 打 "-0.000001"，       %g 打 "-1e-06"
//	科学计数 Redis 打 "1e-7"，            %g 打 "1e-07"
//
// 第一条最要命：GEO 的 score 是 52 位 geohash（约 3.5e15），客户端拿到
// 科学计数法去当整数解析会直接崩。下面按 Redis 的两级规则复刻：
// 先试整数（double2ll），不行再走它的最短表示格式化（fpconv_dtoa）。
func formatScore(score float64) string {
	if math.IsInf(score, 1) {
		return "inf"
	}
	if math.IsInf(score, -1) {
		return "-inf"
	}
	if math.IsNaN(score) {
		return "nan"
	}
	// 能无损转成 int64 的就按整数打。范围限制照搬 Redis，
	// 为的是避开 double 已经无法逐一表示的大整数区间。
	const llMaxHalf = float64(math.MaxInt64 / 2)
	if score >= -llMaxHalf && score <= llMaxHalf {
		if ll := int64(score); float64(ll) == score {
			return strconv.FormatInt(ll, 10)
		}
	}
	return formatShortestRedisStyle(score)
}

// formatShortestRedisStyle 复刻 Redis 的 fpconv_dtoa 输出格式。
//
// 先取最短往返表示，拆成 digits × 10^k，再按 Redis 的三条分支选形态。
// 分支条件里的 7 和 4 是 fpconv 的原始取值，看着魔幻但必须照抄——
// 它们决定了 1e-6 用定点而 1e-7 用科学计数法这样的具体边界。
func formatShortestRedisStyle(v float64) string {
	// 'e' + 精度 -1 给出最短且能精确往返的表示，形如 "-1.2345e-07"
	s := strconv.FormatFloat(v, 'e', -1, 64)
	neg := false
	if s[0] == '-' {
		neg, s = true, s[1:]
	}
	mant, expPart, _ := strings.Cut(s, "e")
	exp10, _ := strconv.Atoi(expPart)
	digits := strings.Replace(mant, ".", "", 1)
	nd := len(digits)
	// 令 v = digits × 10^k
	k := exp10 - (nd - 1)
	absExp := exp10
	if absExp < 0 {
		absExp = -absExp
	}

	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	switch {
	case k >= 0 && absExp < nd+7:
		// 整数形态：补 k 个零
		b.WriteString(digits)
		b.WriteString(strings.Repeat("0", k))
	case k < 0 && (k > -7 || absExp < 4):
		// 定点形态
		offset := nd + k
		if offset <= 0 {
			b.WriteString("0.")
			b.WriteString(strings.Repeat("0", -offset))
			b.WriteString(digits)
		} else {
			b.WriteString(digits[:offset])
			b.WriteByte('.')
			b.WriteString(digits[offset:])
		}
	default:
		// 科学计数形态：指数恒带符号，且不补前导零
		b.WriteByte(digits[0])
		if nd > 1 {
			b.WriteByte('.')
			b.WriteString(digits[1:])
		}
		b.WriteByte('e')
		if exp10 < 0 {
			b.WriteByte('-')
		} else {
			b.WriteByte('+')
		}
		b.WriteString(strconv.Itoa(absExp))
	}
	return b.String()
}
