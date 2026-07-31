package redis

import (
	"sort"
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// 有序集合的字典序范围：ZRANGEBYLEX / ZREVRANGEBYLEX / ZLEXCOUNT / ZREMRANGEBYLEX。
//
// 端点语法与分值区间完全不同，这是最容易写错的地方：
//
//	[member   闭区间
//	(member   开区间
//	-         负无穷（最小的可能成员）
//	+         正无穷（最大的可能成员）
//
// 注意没有裸写成员名的形式——`ZRANGEBYLEX k a b` 是语法错误，必须写 `[a` `[b`。
//
// 这组命令**只有在集合内所有成员分值相同时才有意义**：底层排序是「先比分值、
// 分值相同再比成员名」，分值不同的话按字典序取出来的区间没有实际含义。
// 这是 Redis 的既定约束，我们不额外报错，与它保持一致。

// lexBound 是字典序区间的一个端点。
type lexBound struct {
	value     string
	exclusive bool
	min       bool // `-`：小于任何成员
	max       bool // `+`：大于任何成员
}

// parseLexBound 解析 [x / (x / - / + 四种形态。
func parseLexBound(s string) (lexBound, bool) {
	switch s {
	case "-":
		return lexBound{min: true}, true
	case "+":
		return lexBound{max: true}, true
	}
	if len(s) < 1 {
		return lexBound{}, false
	}
	switch s[0] {
	case '[':
		return lexBound{value: s[1:]}, true
	case '(':
		return lexBound{value: s[1:], exclusive: true}, true
	}
	// 裸成员名不是合法写法，Redis 会报错而不是当成闭区间
	return lexBound{}, false
}

// acceptsLow 判断成员是否满足下界。
func (b lexBound) acceptsLow(member string) bool {
	switch {
	case b.min:
		return true
	case b.max:
		return false
	case b.exclusive:
		return member > b.value
	}
	return member >= b.value
}

// acceptsHigh 判断成员是否满足上界。
func (b lexBound) acceptsHigh(member string) bool {
	switch {
	case b.max:
		return true
	case b.min:
		return false
	case b.exclusive:
		return member < b.value
	}
	return member <= b.value
}

// lexMembers 按字典序区间取出成员（结果按升序）。
func lexMembers(z *SortedSet, min, max lexBound) []string {
	if z == nil {
		return nil
	}
	out := make([]string, 0, 8)
	z.Each(func(member string, _ float64) bool {
		if min.acceptsLow(member) && max.acceptsHigh(member) {
			out = append(out, member)
		}
		return true
	})
	return out
}

// parseLexRangeArgs 解析 key min max，返回解析好的区间。
func parseLexRangeArgs(conn redcon.Conn, minArg, maxArg string, reverse bool) (lexBound, lexBound, bool) {
	// ZREVRANGEBYLEX 的参数顺序是 max min，与正序相反
	if reverse {
		minArg, maxArg = maxArg, minArg
	}
	min, ok1 := parseLexBound(minArg)
	max, ok2 := parseLexBound(maxArg)
	if !ok1 || !ok2 {
		conn.WriteError("ERR min or max not valid string range item")
		return lexBound{}, lexBound{}, false
	}
	return min, max, true
}

// cmdZRangeByLex 处理 ZRANGEBYLEX / ZREVRANGEBYLEX。
func (s *Server) cmdZRangeByLex(conn redcon.Conn, db *RedisDB, args []string, reverse bool) {
	name := "ZRANGEBYLEX"
	if reverse {
		name = "ZREVRANGEBYLEX"
	}
	if len(args) != 3 && len(args) != 6 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	offset, count := 0, -1
	if len(args) == 6 {
		if !equalsIgnoreCase(args[3], "LIMIT") {
			conn.WriteError(errMsgSyntax)
			return
		}
		o, err1 := strconv.Atoi(args[4])
		c, err2 := strconv.Atoi(args[5])
		if err1 != nil || err2 != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		offset, count = o, c
	}
	min, max, ok := parseLexRangeArgs(conn, args[1], args[2], reverse)
	if !ok {
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteArray(0) })
	if zset == nil {
		return
	}

	members := lexMembers(zset, min, max)
	if reverse {
		for i, j := 0, len(members)-1; i < j; i, j = i+1, j-1 {
			members[i], members[j] = members[j], members[i]
		}
	}
	members = applyLexLimit(members, offset, count)
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m)
	}
}

// applyLexLimit 按 LIMIT offset count 截取；count 为负表示取到末尾。
func applyLexLimit(members []string, offset, count int) []string {
	if offset < 0 {
		return nil
	}
	if offset >= len(members) {
		return nil
	}
	members = members[offset:]
	if count >= 0 && count < len(members) {
		members = members[:count]
	}
	return members
}

// cmdZLexCount 处理 ZLEXCOUNT key min max
func (s *Server) cmdZLexCount(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("ZLEXCOUNT"))
		return
	}
	min, max, ok := parseLexRangeArgs(conn, args[1], args[2], false)
	if !ok {
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteInt(0) })
	if zset == nil {
		return
	}
	conn.WriteInt(len(lexMembers(zset, min, max)))
}

// cmdZRemRangeByLex 处理 ZREMRANGEBYLEX key min max
func (s *Server) cmdZRemRangeByLex(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("ZREMRANGEBYLEX"))
		return
	}
	min, max, ok := parseLexRangeArgs(conn, args[1], args[2], false)
	if !ok {
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	zset, exists := db.zsetVal(args[0])
	if !exists {
		conn.WriteInt(0)
		return
	}

	victims := lexMembers(zset, min, max)
	var freed int64
	for _, m := range victims {
		if zset.Remove(m) {
			freed += zsetMemberSize(m)
		}
	}
	tenant.usedBytes -= freed
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	if zset.Len() == 0 {
		db.dropEmptyCollectionUnsafe(args[0])
	}
	conn.WriteInt(len(victims))
}

// cmdSubstr 处理 SUBSTR：GETRANGE 的旧别名，语义完全相同。
func (s *Server) cmdSubstr(conn redcon.Conn, db *RedisDB, args []string) {
	s.cmdGetRange(conn, db, args)
}

// cmdHStrLen 处理 HSTRLEN key field
func (s *Server) cmdHStrLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("HSTRLEN"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteInt(0)
		return
	}
	h, ok := db.hashVal(args[0])
	if !ok {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(len(h[args[1]]))
}

// cmdPushX 处理 LPUSHX / RPUSHX：仅当 key 已存在且是列表时才追加。
func (s *Server) cmdPushX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, front bool) {
	name := "RPUSHX"
	if front {
		name = "LPUSHX"
	}
	if len(args) < 2 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	key, values := args[0], args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	list, exists := db.listVal(key)
	if !exists {
		// 与 LPUSH 的唯一差别就在这里：不存在时不创建
		conn.WriteInt(0)
		return
	}

	var delta int64
	for _, v := range values {
		delta += listElementSize(v)
	}
	if !tenant.hasRoomUnsafe(delta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if front {
		// 逐个压入队首，因此最后一个参数排在最前：
		// LPUSHX k a b c 之后列表是 [c, b, a]
		for _, v := range values {
			list.PushFront(v)
		}
	} else {
		list.PushBack(values...)
	}
	tenant.usedBytes += delta
	tenant.blocking.signalReady(db.index, key, len(values))
	conn.WriteInt(list.Len())
}

// cmdSInterCard 处理 SINTERCARD numkeys key [key ...] [LIMIT n]
//
// 与 SINTER 的差别是只返回交集大小，且能在达到 LIMIT 时提前收手——
// 求一个可能很大的交集只为判断「是否至少有 N 个」时，这能省掉大量工作。
func (s *Server) cmdSInterCard(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("SINTERCARD"))
		return
	}
	numKeys, err := strconv.Atoi(args[0])
	if err != nil {
		conn.WriteError("ERR numkeys should be greater than 0")
		return
	}
	if numKeys <= 0 {
		conn.WriteError("ERR numkeys should be greater than 0")
		return
	}
	if numKeys > len(args)-1 {
		conn.WriteError("ERR Number of keys can't be greater than number of args")
		return
	}
	keys := args[1 : 1+numKeys]

	limit := 0 // 0 表示不限
	rest := args[1+numKeys:]
	if len(rest) > 0 {
		if len(rest) != 2 || !equalsIgnoreCase(rest[0], "LIMIT") {
			conn.WriteError(errMsgSyntax)
			return
		}
		n, e := strconv.Atoi(rest[1])
		if e != nil || n < 0 {
			conn.WriteError("ERR LIMIT can't be negative")
			return
		}
		limit = n
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	n, errMsg := db.interCard(keys, limit)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	conn.WriteInt(n)
}

// cmdMove 处理 MOVE key db：把 key 搬到同租户的另一个逻辑库。
func (s *Server) cmdMove(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("MOVE"))
		return
	}
	dstIndex, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	if dstIndex < 0 || dstIndex >= NumDBs {
		conn.WriteError("ERR DB index is out of range")
		return
	}
	if dstIndex == db.index {
		conn.WriteError("ERR source and destination objects are the same")
		return
	}
	key := args[0]
	dst := tenant.GetDB(dstIndex)

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	e, exists := db.entries[key]
	if !exists {
		conn.WriteInt(0)
		return
	}
	dst.expireIfNeededUnsafe(key)
	if _, taken := dst.entries[key]; taken {
		// 目标库已有同名 key：不覆盖，返回 0
		conn.WriteInt(0)
		return
	}

	// 直接把值搬过去，不做深拷贝——原 entry 随即被删除，
	// 不会出现两个 entry 共享同一块 buffer 的情况（见 entry.buf 不变式第 2 条）
	buf, obj, typ := e.buf, e.obj, e.valueType()
	if typ == TypeString && tenant.storageMode == StorageModeDiskKV {
		buf, _ = db.stringBytes(key)
		_ = tenant.diskKV.set(dst.index, key, buf)
	}
	expireAt := int64(0)
	if e.hasTTL() {
		expireAt = db.ttlKeys[key]
	}
	db.deleteKeyUnsafe(key)

	ne := dst.setKeyTypeUnsafe(key, typ)
	if typ != TypeString || tenant.storageMode == StorageModeMemory {
		ne.buf = buf
	}
	ne.obj = obj
	dst.tenant.usedBytes += dst.estimateEntryMemoryUnsafe(key, ne) - keyBaseSize(key)
	if expireAt != 0 {
		dst.setTTLUnsafe(key, time.Unix(0, expireAt))
	}
	conn.WriteInt(1)
}

// zsetOrSetMembers 把 key 读成「成员 → 分值」的映射。
// zset 直接取分值，set 的每个成员按分值 1 计——这是 Redis 在集合运算里
// 允许混用两种类型的规则。ok=false 表示类型不符。
func zsetOrSetMembers(db *RedisDB, key string) (map[string]float64, bool) {
	e, exists := db.entries[key]
	if !exists || db.keyExpiredNowUnsafe(key) {
		return map[string]float64{}, true
	}
	switch e.valueType() {
	case TypeZSet:
		return e.obj.(*SortedSet).ToMap(), true
	case TypeSet:
		src := e.obj.(map[string]struct{})
		out := make(map[string]float64, len(src))
		for m := range src {
			out[m] = 1
		}
		return out, true
	}
	return nil, false
}

// sortedMemberNames 返回排序后的成员名，保证输出稳定。
// 集合运算的中间结果是 map，不排序的话同一份数据两次调用顺序不同。
func sortedMemberNames(m map[string]float64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// interCard 只数交集的大小，不把交集本身建出来。
//
// SINTERCARD 的全部意义就在这里：调用方只要个数。走 setAlgebra 会先物化整个
// 交集再取 len——两个 200 元素的集合就要 13KB 和 13 次分配，而且 LIMIT 完全
// 失去意义（Redis 数够了就停）。
//
// 做法是拿最小的那个集合去探其余集合：交集不可能大于最小的那个，
// 循环次数因此由最小集合决定，而不是由第一个参数决定。
//
// limit 为 0 表示不限。调用方需已持有 tenant 读锁。
func (db *RedisDB) interCard(keys []string, limit int) (int, string) {
	var inlineSets [8]map[string]struct{}
	sets := inlineSets[:0]
	if len(keys) <= len(inlineSets) {
		sets = inlineSets[:len(keys)]
	} else {
		sets = make([]map[string]struct{}, len(keys))
	}
	hasEmpty := false
	for i, key := range keys {
		if db.wrongTypeUnsafe(key, TypeSet) {
			return 0, ErrMsgWrongType
		}
		if !db.keyExpiredNowUnsafe(key) {
			sets[i], _ = db.setVal(key)
		}
		if len(sets[i]) == 0 {
			hasEmpty = true
		}
	}
	// 类型必须全部校验完才能因空集短路。否则 [空 key, 错误类型 key]
	// 会错误地返回 0，而 Redis 会返回 WRONGTYPE。
	if len(sets) == 0 || hasEmpty {
		return 0, ""
	}

	smallest := 0
	for i, s := range sets {
		if len(s) < len(sets[smallest]) {
			smallest = i
		}
	}

	count := 0
	for m := range sets[smallest] {
		inAll := true
		for i, s := range sets {
			if i == smallest {
				continue
			}
			if _, ok := s[m]; !ok {
				inAll = false
				break
			}
		}
		if !inAll {
			continue
		}
		count++
		// 数够了就走人，这正是 LIMIT 的用途
		if limit > 0 && count >= limit {
			return count, ""
		}
	}
	return count, ""
}
