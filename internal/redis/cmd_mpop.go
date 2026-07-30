package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// 多键弹出与有序集合的阻塞弹出：
// LMPOP / ZMPOP / BLMPOP / BZMPOP / BZPOPMIN / BZPOPMAX。
//
// 阻塞版复用列表那套等待机制（blockingRegistry + waitForList）：
// 它本来就是「按 key 注册等待、被 push 唤醒」的通用结构，不限于列表。
// 因此这几条命令与 BLPOP 一样，在事务与脚本内自动退化为非阻塞——
// 那两个上下文都持着屏障写锁，真阻塞下去会把整个租户挂死。
//
// AOF 记录同样要改写成非阻塞形式：原样记下 BZPOPMIN 会让重放卡住。

// mpopResult 是一次多键弹出的结果。
type mpopResult struct {
	key     string
	members []ZMember // 列表弹出时只用 Member 字段
}

// parseMPopArgs 解析 numkeys key [key ...] <MIN|MAX|LEFT|RIGHT> [COUNT n]
// 返回 keys、方向标记（列表是 LEFT，zset 是 MIN）与 count。
func parseMPopArgs(args []string, forZSet bool) (keys []string, low bool, count int, errMsg string) {
	count = 1
	if len(args) < 2 {
		return nil, false, 0, errMsgSyntax
	}
	numKeys, err := strconv.Atoi(args[0])
	if err != nil {
		return nil, false, 0, errMsgNotInteger
	}
	if numKeys <= 0 {
		return nil, false, 0, "ERR numkeys should be greater than 0"
	}
	if numKeys > len(args)-1 {
		return nil, false, 0, errMsgSyntax
	}
	keys = args[1 : 1+numKeys]

	rest := args[1+numKeys:]
	if len(rest) == 0 {
		return nil, false, 0, errMsgSyntax
	}
	switch {
	case forZSet && equalsIgnoreCase(rest[0], "MIN"):
		low = true
	case forZSet && equalsIgnoreCase(rest[0], "MAX"):
		low = false
	case !forZSet && equalsIgnoreCase(rest[0], "LEFT"):
		low = true
	case !forZSet && equalsIgnoreCase(rest[0], "RIGHT"):
		low = false
	default:
		return nil, false, 0, errMsgSyntax
	}

	rest = rest[1:]
	if len(rest) > 0 {
		if len(rest) != 2 || !equalsIgnoreCase(rest[0], "COUNT") {
			return nil, false, 0, errMsgSyntax
		}
		n, e := strconv.Atoi(rest[1])
		if e != nil || n <= 0 {
			return nil, false, 0, "ERR count should be greater than 0"
		}
		count = n
	}
	return keys, low, count, ""
}

// tryMPop 从第一个非空的 key 上弹出至多 count 个元素。
// 调用方需未持有 tenant 锁；waiter 非 nil 时在同一临界区内完成注册。
// selfAOF 为真时直接追加 AOF（阻塞版走的是自管理路径，通用追加不会执行到）；
// 为假时把效果登记到连接上，由通用路径替换掉原命令。
func (s *Server) tryMPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, keys []string,
	low bool, count int, forZSet bool, selfAOF bool, waiter *listWaiter) (*mpopResult, bool, string) {

	tenant.mu.Lock()
	wantType := TypeList
	if forZSet {
		wantType = TypeZSet
	}

	for _, key := range keys {
		db.expireIfNeededUnsafe(key)
		if db.wrongTypeUnsafe(key, wantType) {
			tenant.mu.Unlock()
			return nil, false, ErrMsgWrongType
		}

		var out []ZMember
		if forZSet {
			z, exists := db.zsetVal(key)
			if !exists || z.Len() == 0 {
				continue
			}
			n := count
			if n > z.Len() {
				n = z.Len()
			}
			picked := z.RangeByRank(0, n-1, !low)
			var freed int64
			for _, m := range picked {
				z.Remove(m.Member)
				freed += zsetMemberSize(m.Member)
				out = append(out, m)
			}
			tenant.usedBytes -= freed
			if tenant.usedBytes < 0 {
				tenant.usedBytes = 0
			}
			if z.Len() == 0 {
				db.dropEmptyCollectionUnsafe(key)
			}
		} else {
			l, exists := db.listVal(key)
			if !exists || l.Len() == 0 {
				continue
			}
			n := count
			if n > l.Len() {
				n = l.Len()
			}
			var freed int64
			for i := 0; i < n; i++ {
				var v string
				if low {
					v, _ = l.PopFront()
				} else {
					v, _ = l.PopBack()
				}
				freed += listElementSize(v)
				out = append(out, ZMember{Member: v})
			}
			tenant.usedBytes -= freed
			if tenant.usedBytes < 0 {
				tenant.usedBytes = 0
			}
			db.releaseListIfEmpty(key, l)
		}
		tenant.mu.Unlock()

		name := mpopEffectName(low, forZSet)
		effArgs := []string{key, strconv.Itoa(len(out))}
		if selfAOF {
			s.recordMPopEffect(tenant, db.index, name, effArgs)
		} else {
			recordEffect(conn, name, effArgs)
		}
		s.invalidateWatchers(tenant, db.index, name, []string{key})
		return &mpopResult{key: key, members: out}, true, ""
	}

	if waiter != nil {
		tenant.blocking.register(waiter)
	}
	tenant.mu.Unlock()
	if !selfAOF {
		// 一个都没弹出来，别让通用路径把 LMPOP 原样记进 AOF
		suppressEffect(conn)
	}
	return nil, false, ""
}

// mpopEffectName 返回等价的非阻塞命令名，用于 AOF 与 WATCH 失效。
func mpopEffectName(low, forZSet bool) string {
	if forZSet {
		if low {
			return "ZPOPMIN"
		}
		return "ZPOPMAX"
	}
	if low {
		return "LPOP"
	}
	return "RPOP"
}

// recordMPopEffect 把弹出改写成确定的非阻塞形式记入 AOF。
//
// 原样记下 BZMPOP 之类会让重放卡住；而且多键形式在重放时未必选中同一个 key
// （各 key 的状态可能已不同），必须固化成「从这个 key 弹 n 个」。
func (s *Server) recordMPopEffect(tenant *TenantStore, dbIndex int, name string, args []string) {
	if s.aof == nil {
		return
	}
	if err := s.aof.AppendRedis(tenant.InstanceID, dbIndex, name, args); err != nil {
		logAOFFailure(tenant.InstanceID, name, err)
	}
}

// writeMPopReply 输出 LMPOP/ZMPOP 的回复：[key, [成员...]]。
// zset 版每个成员是 [member, score] 二元组。
func writeMPopReply(conn redcon.Conn, r *mpopResult, forZSet bool) {
	if r == nil {
		conn.WriteNull()
		return
	}
	conn.WriteArray(2)
	conn.WriteBulkString(r.key)
	if !forZSet {
		conn.WriteArray(len(r.members))
		for _, m := range r.members {
			conn.WriteBulkString(m.Member)
		}
		return
	}
	conn.WriteArray(len(r.members))
	for _, m := range r.members {
		conn.WriteArray(2)
		conn.WriteBulkString(m.Member)
		writeDouble(conn, m.Score)
	}
}

// cmdMPop 处理 LMPOP / ZMPOP（非阻塞）。
func (s *Server) cmdMPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, forZSet bool) {
	name := "LMPOP"
	if forZSet {
		name = "ZMPOP"
	}
	// numkeys + 至少一个 key + 方向词。少于这个数是参数个数错误，
	// 不是语法错误——Redis 的 arity 检查在解析之前
	if len(args) < 3 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	keys, low, count, errMsg := parseMPopArgs(args, forZSet)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	result, _, e := s.tryMPop(conn, tenant, db, keys, low, count, forZSet, false, nil)
	if e != "" {
		conn.WriteError(e)
		return
	}
	writeMPopReply(conn, result, forZSet)
}

// cmdBMPop 处理 BLMPOP / BZMPOP：首参是超时，其余与非阻塞版相同。
func (s *Server) cmdBMPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, forZSet bool) {
	name := "BLMPOP"
	if forZSet {
		name = "BZMPOP"
	}
	// 比非阻塞版多一个 timeout
	if len(args) < 4 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	timeout, ok := parseTimeout(args[0])
	if !ok {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}
	keys, low, count, errMsg := parseMPopArgs(args[1:], forZSet)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	var result *mpopResult
	attempt := func(w *listWaiter) (*blockingPopResult, bool, string) {
		r, found, e := s.tryMPop(conn, tenant, db, keys, low, count, forZSet, true, w)
		if e != "" || !found {
			return nil, found, e
		}
		result = r
		// waitForList 的返回值这里用不上，回一个占位即可
		return &blockingPopResult{key: r.key}, true, ""
	}
	_, e := s.waitForList(conn, tenant, db, keys, timeout, attempt)
	if e != "" {
		conn.WriteError(e)
		return
	}
	writeMPopReply(conn, result, forZSet)
}

// cmdBZPop 处理 BZPOPMIN / BZPOPMAX。
//
// 回复形态与 ZMPOP 不同：这里是扁平的 [key, member, score] 三元组，
// 不是嵌套的。照着 ZMPOP 的形状写会让客户端解析错位。
func (s *Server) cmdBZPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, low bool) {
	name := "BZPOPMAX"
	if low {
		name = "BZPOPMIN"
	}
	if len(args) < 2 {
		conn.WriteError(errWrongArgs(name))
		return
	}
	keys := args[:len(args)-1]
	timeout, ok := parseTimeout(args[len(args)-1])
	if !ok {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	var result *mpopResult
	attempt := func(w *listWaiter) (*blockingPopResult, bool, string) {
		r, found, e := s.tryMPop(conn, tenant, db, keys, low, 1, true, true, w)
		if e != "" || !found {
			return nil, found, e
		}
		result = r
		return &blockingPopResult{key: r.key}, true, ""
	}
	_, e := s.waitForList(conn, tenant, db, keys, timeout, attempt)
	if e != "" {
		conn.WriteError(e)
		return
	}
	if result == nil || len(result.members) == 0 {
		writeNullArray(conn)
		return
	}
	conn.WriteArray(3)
	conn.WriteBulkString(result.key)
	conn.WriteBulkString(result.members[0].Member)
	writeDouble(conn, result.members[0].Score)
}
