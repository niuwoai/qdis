package redis

import (
	"math"
	"sort"
	"strconv"

	"github.com/tidwall/redcon"
)

// 有序集合的集合运算：ZUNION / ZINTER / ZDIFF 与对应的 STORE 版本，
// 外加 ZRANGESTORE。
//
// 三个共同点值得先说清楚：
//
//  1. **源可以是 set**，此时每个成员的分值按 1 计。Redis 允许两种类型混用，
//     排行榜场景里「一个 set 存参与者、一个 zset 存分数」是常见组合。
//  2. WEIGHTS 给每个源一个乘数，AGGREGATE 决定同一成员在多个源里出现时
//     如何合并（SUM / MIN / MAX）。ZDIFF 两者都不支持——差集只保留首个源的分值。
//  3. 非 STORE 版是读命令，STORE 版是写命令。命令表要分开声明，
//     否则从节点会拒掉本可执行的读命令。

const (
	zsetOpUnion = iota
	zsetOpInter
	zsetOpDiff
)

// zsetAggregate 是同一成员出现在多个源时的合并方式。
type zsetAggregate int

const (
	aggSum zsetAggregate = iota
	aggMin
	aggMax
)

// zsetOpSpec 是一次集合运算解析后的参数。
type zsetOpSpec struct {
	keys       []string
	weights    []float64
	aggregate  zsetAggregate
	withScores bool
	limit      int // ZINTERCARD 的 LIMIT，0 表示不限
}

// parseZSetOpArgs 解析 numkeys key... [WEIGHTS ...] [AGGREGATE ...] [WITHSCORES] [LIMIT n]
func parseZSetOpArgs(cmdName string, args []string, allowWeights, allowWithScores, allowLimit bool) (zsetOpSpec, string) {
	spec := zsetOpSpec{aggregate: aggSum}
	if len(args) < 2 {
		return spec, errMsgSyntax
	}
	numKeys, err := strconv.Atoi(args[0])
	if err != nil {
		return spec, "ERR value is not an integer or out of range"
	}
	if numKeys <= 0 {
		return spec, "ERR at least 1 input key is needed for '" + lowerASCII(cmdName) + "' command"
	}
	if numKeys > len(args)-1 {
		return spec, errMsgSyntax
	}
	spec.keys = args[1 : 1+numKeys]
	if allowWeights {
		// 只有 ZUNION/ZINTER 需要权重。ZDIFF/ZINTERCARD 不分配这块切片。
		spec.weights = make([]float64, numKeys)
		for i := range spec.weights {
			spec.weights[i] = 1
		}
	}

	for i := 1 + numKeys; i < len(args); i++ {
		switch {
		case allowWeights && equalsIgnoreCase(args[i], "WEIGHTS"):
			if i+numKeys >= len(args) {
				return spec, errMsgSyntax
			}
			for j := 0; j < numKeys; j++ {
				w, e := strconv.ParseFloat(args[i+1+j], 64)
				if e != nil {
					return spec, "ERR weight value is not a float"
				}
				spec.weights[j] = w
			}
			i += numKeys
		case allowWeights && equalsIgnoreCase(args[i], "AGGREGATE"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			switch {
			case equalsIgnoreCase(args[i+1], "SUM"):
				spec.aggregate = aggSum
			case equalsIgnoreCase(args[i+1], "MIN"):
				spec.aggregate = aggMin
			case equalsIgnoreCase(args[i+1], "MAX"):
				spec.aggregate = aggMax
			default:
				return spec, errMsgSyntax
			}
			i++
		case allowWithScores && equalsIgnoreCase(args[i], "WITHSCORES"):
			spec.withScores = true
		case allowLimit && equalsIgnoreCase(args[i], "LIMIT"):
			if i+1 >= len(args) {
				return spec, errMsgSyntax
			}
			n, e := strconv.Atoi(args[i+1])
			if e != nil || n < 0 {
				return spec, "ERR LIMIT can't be negative"
			}
			spec.limit = n
			i++
		default:
			return spec, errMsgSyntax
		}
	}
	return spec, ""
}

// zsetAlgebra 计算集合运算的结果。errMsg 非空表示类型不符。
func zsetAlgebra(db *RedisDB, op int, spec zsetOpSpec) (map[string]float64, string) {
	sources := make([]map[string]float64, 0, len(spec.keys))
	for _, key := range spec.keys {
		m, ok := zsetOrSetMembers(db, key)
		if !ok {
			return nil, ErrMsgWrongType
		}
		sources = append(sources, m)
	}

	result := make(map[string]float64)
	switch op {
	case zsetOpUnion:
		for i, src := range sources {
			for member, score := range src {
				weighted := applyWeight(score, spec.weights[i])
				if cur, seen := result[member]; seen {
					result[member] = combineScores(cur, weighted, spec.aggregate)
				} else {
					result[member] = weighted
				}
			}
		}

	case zsetOpInter:
		if len(sources) == 0 {
			return result, ""
		}
		for member, score := range sources[0] {
			acc := applyWeight(score, spec.weights[0])
			inAll := true
			for i := 1; i < len(sources); i++ {
				other, ok := sources[i][member]
				if !ok {
					inAll = false
					break
				}
				acc = combineScores(acc, applyWeight(other, spec.weights[i]), spec.aggregate)
			}
			if inAll {
				result[member] = acc
			}
		}

	case zsetOpDiff:
		// 差集不支持 WEIGHTS/AGGREGATE，分值原样取自首个源
		if len(sources) == 0 {
			return result, ""
		}
		for member, score := range sources[0] {
			found := false
			for i := 1; i < len(sources); i++ {
				if _, ok := sources[i][member]; ok {
					found = true
					break
				}
			}
			if !found {
				result[member] = score
			}
		}
	}
	return result, ""
}

// applyWeight 乘上权重。
//
// 单独一个函数是为了处理 0 × ±inf：按 IEEE 754 那是 NaN，而 Redis 在这里
// 规定结果为 0。不特判的话，`ZUNIONSTORE ... WEIGHTS 0` 作用在含 inf 分值的
// 集合上会产出 NaN，之后所有比较都会失效。
func applyWeight(score, weight float64) float64 {
	if weight == 0 && math.IsInf(score, 0) {
		return 0
	}
	v := score * weight
	if math.IsNaN(v) {
		return 0
	}
	return v
}

// combineScores 按聚合方式合并两个分值。
func combineScores(a, b float64, agg zsetAggregate) float64 {
	switch agg {
	case aggMin:
		return math.Min(a, b)
	case aggMax:
		return math.Max(a, b)
	}
	// SUM：+inf 与 -inf 相加在 Redis 里定义为 0，而不是 NaN
	v := a + b
	if math.IsNaN(v) {
		return 0
	}
	return v
}

// writeZSetOpResult 按分值升序（同分按成员名）输出结果。
func writeZSetOpResult(conn redcon.Conn, result map[string]float64, withScores bool) {
	members := sortMembersByScore(result)
	if !withScores {
		conn.WriteArray(len(members))
		for _, m := range members {
			conn.WriteBulkString(m.Member)
		}
		return
	}
	writeScoredMembers(conn, members)
}

// sortMembersByScore 把结果排成 Redis 的输出顺序：分值升序，同分按成员名升序。
func sortMembersByScore(result map[string]float64) []ZMember {
	out := make([]ZMember, 0, len(result))
	for _, m := range sortedMemberNames(result) {
		out = append(out, ZMember{Member: m, Score: result[m]})
	}
	// sortedMemberNames 已按成员名排好，这里再按分值做一次稳定排序，
	// 同分值的相对顺序（成员名升序）因此得以保留
	stableSortByScore(out)
	return out
}

// cmdZSetOp 处理 ZUNION / ZINTER / ZDIFF（只读）。
func (s *Server) cmdZSetOp(conn redcon.Conn, db *RedisDB, op int, name string, args []string) {
	spec, errMsg := parseZSetOpArgs(name, args, op != zsetOpDiff, true, false)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	result, e := zsetAlgebra(db, op, spec)
	if e != "" {
		conn.WriteError(e)
		return
	}
	writeZSetOpResult(conn, result, spec.withScores)
}

// cmdZSetOpStore 处理 ZUNIONSTORE / ZINTERSTORE / ZDIFFSTORE（写）。
func (s *Server) cmdZSetOpStore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, op int, name string, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	dst := args[0]
	spec, errMsg := parseZSetOpArgs(name, args[1:], op != zsetOpDiff, false, false)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	result, e := zsetAlgebra(db, op, spec)
	if e != "" {
		conn.WriteError(e)
		return
	}
	s.storeZSetResult(conn, tenant, db, dst, result)
}

// storeZSetResult 把运算结果写成目标 zset。
// 与 Redis 一致：结果为空时删除目标，而不是留一个空集合。
func (s *Server) storeZSetResult(conn redcon.Conn, tenant *TenantStore, db *RedisDB, dst string, result map[string]float64) {
	// 目标是什么类型都不影响：STORE 是整体替换，会把旧值连类型一起换掉。
	// 这里若加类型校验，`ZINTERSTORE 一个已存在的 string` 会误报 WRONGTYPE。
	oldSize := db.estimateKeyMemoryUnsafe(dst)

	if len(result) == 0 {
		if _, exists := db.entries[dst]; exists {
			db.deleteKeyUnsafe(dst)
		}
		conn.WriteInt(0)
		return
	}

	z := NewSortedSet()
	for member, score := range result {
		z.Add(member, score)
	}
	newSize := tenant.EstimateMemory(dst, z)
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if _, exists := db.entries[dst]; exists {
		db.deleteKeyUnsafe(dst)
	}
	db.setKeyTypeUnsafe(dst, TypeZSet).obj = z
	tenant.usedBytes += newSize - keyBaseSize(dst)
	tenant.blocking.signalReady(db.index, dst, len(result))
	conn.WriteInt(len(result))
}

// cmdZInterCard 处理 ZINTERCARD numkeys key [key ...] [LIMIT n]
func (s *Server) cmdZInterCard(conn redcon.Conn, db *RedisDB, args []string) {
	spec, errMsg := parseZSetOpArgs("ZINTERCARD", args, false, false, true)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	n, e := db.zinterCard(spec.keys, spec.limit)
	if e != "" {
		conn.WriteError(e)
		return
	}
	conn.WriteInt(n)
}

// zinterCard 直接统计 set/zset 交集大小，不把各输入转换成 map[member]score，
// 也不物化交集结果。ZINTERCARD 不返回分值，构造那些中间对象纯属白忙。
//
// 做法与 SINTERCARD 相同：选成员最少的源遍历，对其余源做 O(1) 成员查询；
// LIMIT 命中后立即停止。所有源必须先完成类型校验，不能因为前面遇到空 key
// 就漏掉后面的 WRONGTYPE。
func (db *RedisDB) zinterCard(keys []string, limit int) (int, string) {
	var inlineSources [8]zinterCardSource
	sources := inlineSources[:0]
	if len(keys) <= len(inlineSources) {
		sources = inlineSources[:len(keys)]
	} else {
		sources = make([]zinterCardSource, len(keys))
	}
	hasEmpty := false
	for i, key := range keys {
		e, exists := db.entries[key]
		if !exists || db.keyExpiredNowUnsafe(key) {
			hasEmpty = true
			continue
		}
		switch e.valueType() {
		case TypeSet:
			sources[i].set = e.obj.(map[string]struct{})
		case TypeZSet:
			sources[i].zset = e.obj.(*SortedSet)
		default:
			return 0, ErrMsgWrongType
		}
		if sources[i].len() == 0 {
			hasEmpty = true
		}
	}
	if len(sources) == 0 || hasEmpty {
		return 0, ""
	}

	smallest := 0
	for i := 1; i < len(sources); i++ {
		if sources[i].len() < sources[smallest].len() {
			smallest = i
		}
	}

	return countZInterSources(sources, smallest, limit), ""
}

type zinterCardSource struct {
	set  map[string]struct{}
	zset *SortedSet
}

func (s zinterCardSource) len() int {
	if s.set != nil {
		return len(s.set)
	}
	return s.zset.Len()
}

func (s zinterCardSource) contains(member string) bool {
	if s.set != nil {
		_, exists := s.set[member]
		return exists
	}
	_, exists := s.zset.Score(member)
	return exists
}

func countZInterSources(sources []zinterCardSource, smallest, limit int) int {
	count := 0
	if sources[smallest].set != nil {
		for member := range sources[smallest].set {
			if !zinterMemberInAllSources(sources, smallest, member) {
				continue
			}
			count++
			if limit > 0 && count >= limit {
				return count
			}
		}
		return count
	}
	for member := range sources[smallest].zset.dict {
		if !zinterMemberInAllSources(sources, smallest, member) {
			continue
		}
		count++
		if limit > 0 && count >= limit {
			return count
		}
	}
	return count
}

func zinterMemberInAllSources(sources []zinterCardSource, smallest int, member string) bool {
	for i := range sources {
		if i != smallest && !sources[i].contains(member) {
			return false
		}
	}
	return true
}

// cmdZRangeStore 处理 ZRANGESTORE dst src min max [BYSCORE|BYLEX] [REV] [LIMIT o c]
//
// 它是 ZRANGE 的「把结果存起来」版本，因此三种取值方式（按排名、按分值、
// 按字典序）都要支持——这也是它比其他 STORE 命令啰嗦的原因。
func (s *Server) cmdZRangeStore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError(errWrongArgs("ZRANGESTORE"))
		return
	}
	dst, src, minArg, maxArg := args[0], args[1], args[2], args[3]

	byScore, byLex, rev := false, false, false
	hasLimit := false
	offset, count := 0, -1
	for i := 4; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "BYSCORE"):
			byScore = true
		case equalsIgnoreCase(args[i], "BYLEX"):
			byLex = true
		case equalsIgnoreCase(args[i], "REV"):
			rev = true
		case equalsIgnoreCase(args[i], "LIMIT") && i+2 < len(args):
			o, err1 := strconv.Atoi(args[i+1])
			c, err2 := strconv.Atoi(args[i+2])
			if err1 != nil || err2 != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			offset, count, hasLimit = o, c, true
			i += 2
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}
	if byScore && byLex {
		conn.WriteError(errMsgSyntax)
		return
	}
	if hasLimit && !byScore && !byLex {
		conn.WriteError("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(src)
	if db.wrongTypeUnsafe(src, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	zset, _ := db.zsetVal(src)

	picked, errMsg := zrangeStoreSelect(zset, minArg, maxArg, byScore, byLex, rev, offset, count)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	result := make(map[string]float64, len(picked))
	for _, m := range picked {
		result[m.Member] = m.Score
	}
	s.storeZSetResult(conn, tenant, db, dst, result)
}

// zrangeStoreSelect 按三种取值方式之一挑出成员。
func zrangeStoreSelect(zset *SortedSet, minArg, maxArg string,
	byScore, byLex, rev bool, offset, count int) ([]ZMember, string) {

	if zset == nil {
		return nil, ""
	}
	switch {
	case byLex:
		lo, hi := minArg, maxArg
		if rev {
			lo, hi = maxArg, minArg
		}
		min, ok1 := parseLexBound(lo)
		max, ok2 := parseLexBound(hi)
		if !ok1 || !ok2 {
			return nil, "ERR min or max not valid string range item"
		}
		names := lexMembers(zset, min, max)
		if rev {
			for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
				names[i], names[j] = names[j], names[i]
			}
		}
		names = applyLexLimit(names, offset, count)
		out := make([]ZMember, 0, len(names))
		for _, n := range names {
			sc, _ := zset.Score(n)
			out = append(out, ZMember{Member: n, Score: sc})
		}
		return out, ""

	case byScore:
		lo, hi := minArg, maxArg
		if rev {
			lo, hi = maxArg, minArg
		}
		min, ok1 := parseScoreBound(lo)
		max, ok2 := parseScoreBound(hi)
		if !ok1 || !ok2 {
			return nil, "ERR min or max is not a float"
		}
		return zset.RangeByScore(min, max, offset, count, rev), ""

	default:
		start, err1 := strconv.Atoi(minArg)
		stop, err2 := strconv.Atoi(maxArg)
		if err1 != nil || err2 != nil {
			return nil, errMsgNotInteger
		}
		// RangeByRank 只认非负下标，负数要先归一化——ZRANGE 走的也是这条，
		// 漏掉它会让 `0 -1` 这种「取全部」的常见写法返回空
		s, e, ok := normalizeRankRange(start, stop, zset.Len())
		if !ok {
			return nil, ""
		}
		return zset.RangeByRank(s, e, rev), ""
	}
}

// stableSortByScore 按分值稳定排序，保留同分值时输入的相对顺序。
func stableSortByScore(members []ZMember) {
	sort.SliceStable(members, func(i, j int) bool { return members[i].Score < members[j].Score })
}
