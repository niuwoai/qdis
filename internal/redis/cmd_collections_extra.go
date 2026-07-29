package redis

import (
	"math/rand"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// 集合类命令补齐批（哈希 / 集合 / 有序集合）。
//
// 复制正确性提醒：SPOP 是随机弹出，主从各自执行必然分叉——它通过
// trackingConn.effective 把实际弹出的成员改写成确定性的 SREM 进入
// AOF/复制流（机制同阻塞命令的 BLPOP→LPOP）。
// SRANDMEMBER/HRANDFIELD/ZRANDMEMBER 只读，不受此约束。
// HSCAN/SSCAN/ZSCAN 采用单批返回（游标恒回 0）：SCAN 契约允许服务端
// 一次给全；容器内元素数受租户内存配额约束，不会失控。

// ── 哈希 ─────────────────────────────────────────────────────────

// cmdHMGet 处理 HMGET：逐字段取值，缺失为 nil
func (s *Server) cmdHMGet(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'HMGET' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var hash map[string]string
	if !db.keyExpiredNowUnsafe(args[0]) {
		hash, _ = db.hashVal(args[0])
	}
	conn.WriteArray(len(args) - 1)
	for _, f := range args[1:] {
		if v, ok := hash[f]; ok {
			conn.WriteBulkString(v)
		} else {
			conn.WriteNull()
		}
	}
}

// cmdHMSet 处理 HMSET：语义同 HSET，但按老协议回 OK
func (s *Server) cmdHMSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	shim := &statusShimConn{Conn: conn}
	s.cmdHSet(shim, tenant, db, args)
	if !shim.failed {
		conn.WriteString("OK")
	}
}

// statusShimConn 吞掉内层命令的整数回复、放行错误，供别名命令改写响应。
type statusShimConn struct {
	redcon.Conn
	failed bool
}

func (c *statusShimConn) WriteInt(int)     {}
func (c *statusShimConn) WriteInt64(int64) {}
func (c *statusShimConn) WriteError(msg string) {
	c.failed = true
	c.Conn.WriteError(msg)
}

// hashRead 是哈希只读命令的公共骨架
func (s *Server) hashRead(conn redcon.Conn, db *RedisDB, key string, reply func(hash map[string]string)) {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var hash map[string]string
	if !db.keyExpiredNowUnsafe(key) {
		hash, _ = db.hashVal(key)
	}
	reply(hash)
}

// cmdHLen 处理 HLEN
func (s *Server) cmdHLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HLEN' command")
		return
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) { conn.WriteInt(len(h)) })
}

// cmdHKeys 处理 HKEYS
func (s *Server) cmdHKeys(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HKEYS' command")
		return
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) {
		conn.WriteArray(len(h))
		for f := range h {
			conn.WriteBulkString(f)
		}
	})
}

// cmdHVals 处理 HVALS
func (s *Server) cmdHVals(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HVALS' command")
		return
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) {
		conn.WriteArray(len(h))
		for _, v := range h {
			conn.WriteBulkString(v)
		}
	})
}

// cmdHExists 处理 HEXISTS
func (s *Server) cmdHExists(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'HEXISTS' command")
		return
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) {
		if _, ok := h[args[1]]; ok {
			conn.WriteInt(1)
		} else {
			conn.WriteInt(0)
		}
	})
}

// cmdHSetNX 处理 HSETNX：字段已存在则不写
func (s *Server) cmdHSetNX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'HSETNX' command")
		return
	}
	key, field, value := args[0], args[1], args[2]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, exists := db.hashVal(key)
	if exists {
		if _, has := hash[field]; has {
			conn.WriteInt(0)
			return
		}
	}
	delta := hashFieldSize(field, value) + db.newKeyBaseCharge(key)
	if !tenant.hasRoomUnsafe(delta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if !exists {
		hash = make(map[string]string)
		db.setKeyTypeUnsafe(key, TypeHash).obj = hash
	}
	hash[field] = value
	tenant.usedBytes += hashFieldSize(field, value)
	conn.WriteInt(1)
}

// cmdHIncrByFloat 处理 HINCRBYFLOAT
func (s *Server) cmdHIncrByFloat(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'HINCRBYFLOAT' command")
		return
	}
	delta, err := strconv.ParseFloat(args[2], 64)
	if err != nil {
		conn.WriteError("ERR value is not a valid float")
		return
	}
	key, field := args[0], args[1]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, exists := db.hashVal(key)
	cur := 0.0
	oldCost := int64(0)
	if exists {
		if old, has := hash[field]; has {
			cur, err = strconv.ParseFloat(old, 64)
			if err != nil {
				conn.WriteError("ERR hash value is not a float")
				return
			}
			oldCost = hashFieldSize(field, old)
		}
	}
	newVal := strconv.FormatFloat(cur+delta, 'f', -1, 64)
	charge := hashFieldSize(field, newVal) - oldCost
	if !exists {
		charge += db.newKeyBaseCharge(key)
	}
	if !tenant.hasRoomUnsafe(charge) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if !exists {
		hash = make(map[string]string)
		db.setKeyTypeUnsafe(key, TypeHash).obj = hash
	}
	hash[field] = newVal
	tenant.usedBytes += hashFieldSize(field, newVal) - oldCost
	conn.WriteBulkString(newVal)
}

// cmdHRandField 处理 HRANDFIELD key [count [WITHVALUES]]
func (s *Server) cmdHRandField(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 || len(args) > 3 {
		conn.WriteError("ERR wrong number of arguments for 'HRANDFIELD' command")
		return
	}
	withValues := len(args) == 3 && equalsIgnoreCase(args[2], "WITHVALUES")
	if len(args) == 3 && !withValues {
		conn.WriteError(errMsgSyntax)
		return
	}
	count, hasCount := 1, false
	if len(args) >= 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		count, hasCount = n, true
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) {
		fields := make([]string, 0, len(h))
		for f := range h {
			fields = append(fields, f)
		}
		if !hasCount {
			if len(fields) == 0 {
				conn.WriteNull()
				return
			}
			conn.WriteBulkString(fields[rand.Intn(len(fields))])
			return
		}
		picked := pickRandom(fields, count)
		if withValues {
			pairs := make([]string, 0, len(picked)*2)
			for _, f := range picked {
				pairs = append(pairs, f, h[f])
			}
			writeFieldValuePairs(conn, pairs)
			return
		}
		conn.WriteArray(len(picked))
		for _, f := range picked {
			conn.WriteBulkString(f)
		}
	})
}

// pickRandom 按 Redis 语义选取：count>0 去重（上限为全集），count<0 可重复。
func pickRandom(pool []string, count int) []string {
	if len(pool) == 0 || count == 0 {
		return nil
	}
	if count < 0 {
		out := make([]string, -count)
		for i := range out {
			out[i] = pool[rand.Intn(len(pool))]
		}
		return out
	}
	if count >= len(pool) {
		return pool
	}
	rand.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
	return pool[:count]
}

// scanReply 输出 *SCAN 家族的单批完整结果（游标恒 0）
func scanReply(conn redcon.Conn, pairs []string) {
	conn.WriteArray(2)
	conn.WriteBulkString("0")
	conn.WriteArray(len(pairs))
	for _, p := range pairs {
		conn.WriteBulkString(p)
	}
}

// parseSubScan 解析 HSCAN/SSCAN/ZSCAN 的 cursor [MATCH p] [COUNT n]
func parseSubScan(args []string) (pattern string, errMsg string) {
	if _, err := strconv.ParseUint(args[0], 10, 64); err != nil {
		return "", "ERR invalid cursor"
	}
	pattern = "*"
	rest := args[1:]
	for i := 0; i < len(rest); i++ {
		switch strings.ToUpper(rest[i]) {
		case "MATCH":
			if i+1 >= len(rest) {
				return "", errMsgSyntax
			}
			pattern = rest[i+1]
			i++
		case "COUNT":
			if i+1 >= len(rest) {
				return "", errMsgSyntax
			}
			i++ // 单批返回，COUNT 仅作校验
		default:
			return "", errMsgSyntax
		}
	}
	return pattern, ""
}

// cmdHScan 处理 HSCAN
func (s *Server) cmdHScan(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'HSCAN' command")
		return
	}
	pattern, errMsg := parseSubScan(args[1:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	s.hashRead(conn, db, args[0], func(h map[string]string) {
		pairs := make([]string, 0, len(h)*2)
		for f, v := range h {
			if matchGlobPattern(pattern, f) {
				pairs = append(pairs, f, v)
			}
		}
		scanReply(conn, pairs)
	})
}

// ── 集合 ─────────────────────────────────────────────────────────

// setAlgebra 计算多个集合的交/并/差。op: 0 交、1 并、2 差（以首集合为基）。
func (db *RedisDB) setAlgebra(op int, keys []string) (map[string]struct{}, string) {
	result := make(map[string]struct{})
	for i, key := range keys {
		if db.wrongTypeUnsafe(key, TypeSet) {
			return nil, ErrMsgWrongType
		}
		var cur map[string]struct{}
		if !db.keyExpiredNowUnsafe(key) {
			cur, _ = db.setVal(key)
		}
		switch {
		case i == 0:
			for m := range cur {
				result[m] = struct{}{}
			}
		case op == 0: // 交
			for m := range result {
				if _, ok := cur[m]; !ok {
					delete(result, m)
				}
			}
		case op == 1: // 并
			for m := range cur {
				result[m] = struct{}{}
			}
		default: // 差
			for m := range cur {
				delete(result, m)
			}
		}
	}
	return result, ""
}

// cmdSetAlgebra 处理 SINTER/SUNION/SDIFF
func (s *Server) cmdSetAlgebra(conn redcon.Conn, db *RedisDB, op int, name string, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return
	}
	db.tenant.mu.RLock()
	result, errMsg := db.setAlgebra(op, args)
	db.tenant.mu.RUnlock()
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	// RESP3 下 SUNION/SINTER/SDIFF 都是 set 类型
	writeSetLen(conn, len(result))
	for m := range result {
		conn.WriteBulkString(m)
	}
}

// cmdSetAlgebraStore 处理 SINTERSTORE/SUNIONSTORE/SDIFFSTORE
func (s *Server) cmdSetAlgebraStore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, op int, name string, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return
	}
	dst := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	result, errMsg := db.setAlgebra(op, args[1:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	oldSize := db.estimateKeyMemoryUnsafe(dst)
	newSize := int64(0)
	if len(result) > 0 {
		newSize = tenant.EstimateMemory(dst, result)
	}
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if _, exists := db.entries[dst]; exists {
		db.deleteKeyUnsafe(dst)
	}
	if len(result) > 0 {
		db.setKeyTypeUnsafe(dst, TypeSet).obj = result
		tenant.usedBytes += newSize - keyBaseSize(dst)
	}
	conn.WriteInt(len(result))
}

// cmdSPop 处理 SPOP key [count]。
// 随机弹出的结果通过 effective 机制以 SREM 形式进入 AOF/复制流。
func (s *Server) cmdSPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'SPOP' command")
		return
	}
	count, hasCount := 1, false
	if len(args) == 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 {
			conn.WriteError("ERR value is out of range, must be positive")
			return
		}
		count, hasCount = n, true
	}
	key := args[0]

	tenant.mu.Lock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeSet) {
		tenant.mu.Unlock()
		conn.WriteError(ErrMsgWrongType)
		return
	}
	set, ok := db.setVal(key)
	if !ok || count == 0 {
		tenant.mu.Unlock()
		if hasCount {
			writeSetLen(conn, 0)
		} else {
			conn.WriteNull()
		}
		return
	}

	var picked []string
	if !hasCount || count == 1 {
		// 单个弹出走 O(1)：map 遍历起点随机，取首个即近似随机采样。
		// 此前收集全量成员再选，大集合上单次 SPOP 退化为 O(n)，
		// 实测吞吐只有真实 Redis 的一半。
		for m := range set {
			picked = []string{m}
			break
		}
	} else {
		members := make([]string, 0, len(set))
		for m := range set {
			members = append(members, m)
		}
		picked = pickRandom(members, count)
	}
	var freed int64
	for _, m := range picked {
		delete(set, m)
		freed += setMemberSize(m)
	}
	tenant.usedBytes -= freed
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	if len(set) == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
	tenant.mu.Unlock()

	// 把随机结果固化成确定性的 SREM，供 AOF 与从节点原样应用
	if len(picked) > 0 {
		recordEffect(conn, "SREM", append([]string{key}, picked...))
	}

	if hasCount {
		// 带 count 的 SPOP 在 RESP3 下是 set；不带 count 的返回单个成员，
		// 两种协议下都是普通 bulk string
		writeSetLen(conn, len(picked))
		for _, m := range picked {
			conn.WriteBulkString(m)
		}
		return
	}
	conn.WriteBulkString(picked[0])
}

// cmdSRandMember 处理 SRANDMEMBER key [count]（只读）
func (s *Server) cmdSRandMember(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'SRANDMEMBER' command")
		return
	}
	count, hasCount := 1, false
	if len(args) == 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		count, hasCount = n, true
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var set map[string]struct{}
	if !db.keyExpiredNowUnsafe(args[0]) {
		set, _ = db.setVal(args[0])
	}
	if !hasCount {
		for m := range set {
			conn.WriteBulkString(m)
			return
		}
		conn.WriteNull()
		return
	}
	members := make([]string, 0, len(set))
	for m := range set {
		members = append(members, m)
	}
	picked := pickRandom(members, count)
	conn.WriteArray(len(picked))
	for _, m := range picked {
		conn.WriteBulkString(m)
	}
}

// cmdSMove 处理 SMOVE src dst member
func (s *Server) cmdSMove(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'SMOVE' command")
		return
	}
	src, dst, member := args[0], args[1], args[2]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(src)
	db.expireIfNeededUnsafe(dst)
	if db.wrongTypeUnsafe(src, TypeSet) || db.wrongTypeUnsafe(dst, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	srcSet, ok := db.setVal(src)
	if !ok {
		conn.WriteInt(0)
		return
	}
	if _, has := srcSet[member]; !has {
		conn.WriteInt(0)
		return
	}
	dstSet, dstExists := db.setVal(dst)
	// 源减目标增，成员成本相抵；仅目标可能新建 key
	if !dstExists {
		if !tenant.hasRoomUnsafe(db.newKeyBaseCharge(dst)) {
			conn.WriteError(errMsgMemoryLimit)
			return
		}
		dstSet = make(map[string]struct{})
		db.setKeyTypeUnsafe(dst, TypeSet).obj = dstSet
	}
	delete(srcSet, member)
	if _, dup := dstSet[member]; dup {
		// 目标已有该成员：净效果是源侧成本被释放
		tenant.usedBytes -= setMemberSize(member)
		if tenant.usedBytes < 0 {
			tenant.usedBytes = 0
		}
	} else {
		dstSet[member] = struct{}{}
	}
	if len(srcSet) == 0 {
		db.dropEmptyCollectionUnsafe(src)
	}
	conn.WriteInt(1)
}

// cmdSMIsMember 处理 SMISMEMBER key member...
func (s *Server) cmdSMIsMember(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SMISMEMBER' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var set map[string]struct{}
	if !db.keyExpiredNowUnsafe(args[0]) {
		set, _ = db.setVal(args[0])
	}
	conn.WriteArray(len(args) - 1)
	for _, m := range args[1:] {
		if _, ok := set[m]; ok {
			conn.WriteInt(1)
		} else {
			conn.WriteInt(0)
		}
	}
}

// cmdSScan 处理 SSCAN
func (s *Server) cmdSScan(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SSCAN' command")
		return
	}
	pattern, errMsg := parseSubScan(args[1:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var set map[string]struct{}
	if !db.keyExpiredNowUnsafe(args[0]) {
		set, _ = db.setVal(args[0])
	}
	out := make([]string, 0, len(set))
	for m := range set {
		if matchGlobPattern(pattern, m) {
			out = append(out, m)
		}
	}
	scanReply(conn, out)
}

// ── 有序集合 ─────────────────────────────────────────────────────

// cmdZPop 处理 ZPOPMIN/ZPOPMAX key [count]
func (s *Server) cmdZPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, reverse bool, name string, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return
	}
	count := 1
	if len(args) == 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 {
			conn.WriteError(errMsgNotInteger)
			return
		}
		count = n
	}
	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	zset, ok := db.zsetVal(key)
	if !ok || count == 0 {
		conn.WriteArray(0)
		return
	}
	popped := zset.RangeByRank(0, count-1, reverse)
	var freed int64
	for _, m := range popped {
		zset.Remove(m.Member)
		freed += zsetMemberSize(m.Member)
	}
	tenant.usedBytes -= freed
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	if zset.Len() == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
	// 与带 WITHSCORES 的范围查询不同：ZPOPMIN/MAX 在 RESP3 下仍是扁平数组，
	// 只有分值变成 double。实测确认，不要想当然地改成嵌套二元组。
	conn.WriteArray(len(popped) * 2)
	for _, m := range popped {
		conn.WriteBulkString(m.Member)
		writeDouble(conn, m.Score)
	}
}

// cmdZRemRangeByRank 处理 ZREMRANGEBYRANK key start stop
func (s *Server) cmdZRemRangeByRank(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZREMRANGEBYRANK' command")
		return
	}
	start, err1 := strconv.Atoi(args[1])
	stop, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	s.zremRange(conn, tenant, db, args[0], func(z *SortedSet) []ZMember {
		return z.RangeByRank(start, stop, false)
	})
}

// cmdZRemRangeByScore 处理 ZREMRANGEBYSCORE key min max
func (s *Server) cmdZRemRangeByScore(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZREMRANGEBYSCORE' command")
		return
	}
	lo, ok1 := parseScoreBound(args[1])
	hi, ok2 := parseScoreBound(args[2])
	if !ok1 || !ok2 {
		conn.WriteError("ERR min or max is not a float")
		return
	}
	s.zremRange(conn, tenant, db, args[0], func(z *SortedSet) []ZMember {
		return z.RangeByScore(lo, hi, 0, -1, false)
	})
}

// zremRange 是范围删除的公共骨架
func (s *Server) zremRange(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, pick func(z *SortedSet) []ZMember) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	zset, ok := db.zsetVal(key)
	if !ok {
		conn.WriteInt(0)
		return
	}
	victims := pick(zset)
	var freed int64
	for _, m := range victims {
		zset.Remove(m.Member)
		freed += zsetMemberSize(m.Member)
	}
	tenant.usedBytes -= freed
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	if zset.Len() == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
	conn.WriteInt(len(victims))
}

// cmdZMScore 处理 ZMSCORE key member...
func (s *Server) cmdZMScore(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'ZMSCORE' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var zset *SortedSet
	if !db.keyExpiredNowUnsafe(args[0]) {
		zset, _ = db.zsetVal(args[0])
	}
	conn.WriteArray(len(args) - 1)
	for _, m := range args[1:] {
		if zset != nil {
			if score, ok := zset.Score(m); ok {
				writeDouble(conn, score)
				continue
			}
		}
		conn.WriteNull()
	}
}

// cmdZRandMember 处理 ZRANDMEMBER key [count [WITHSCORES]]（只读）
func (s *Server) cmdZRandMember(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 || len(args) > 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZRANDMEMBER' command")
		return
	}
	withScores := len(args) == 3 && equalsIgnoreCase(args[2], "WITHSCORES")
	if len(args) == 3 && !withScores {
		conn.WriteError(errMsgSyntax)
		return
	}
	count, hasCount := 1, false
	if len(args) >= 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		count, hasCount = n, true
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var zset *SortedSet
	if !db.keyExpiredNowUnsafe(args[0]) {
		zset, _ = db.zsetVal(args[0])
	}
	var members []string
	if zset != nil {
		zset.Each(func(m string, _ float64) bool {
			members = append(members, m)
			return true
		})
	}
	if !hasCount {
		if len(members) == 0 {
			conn.WriteNull()
			return
		}
		conn.WriteBulkString(members[rand.Intn(len(members))])
		return
	}
	picked := pickRandom(members, count)
	if withScores {
		scored := make([]ZMember, 0, len(picked))
		for _, m := range picked {
			score, _ := zset.Score(m)
			scored = append(scored, ZMember{Member: m, Score: score})
		}
		writeScoredMembers(conn, scored)
		return
	}
	conn.WriteArray(len(picked))
	for _, m := range picked {
		conn.WriteBulkString(m)
	}
}

// cmdZScan 处理 ZSCAN
func (s *Server) cmdZScan(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'ZSCAN' command")
		return
	}
	pattern, errMsg := parseSubScan(args[1:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var pairs []string
	if !db.keyExpiredNowUnsafe(args[0]) {
		if zset, ok := db.zsetVal(args[0]); ok {
			zset.Each(func(m string, score float64) bool {
				if matchGlobPattern(pattern, m) {
					pairs = append(pairs, m, formatScore(score))
				}
				return true
			})
		}
	}
	scanReply(conn, pairs)
}
