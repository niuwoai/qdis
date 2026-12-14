package redis

import (
	"math"

	"github.com/tidwall/redcon"
)

// normalizeRankRange 把 Redis 的负数下标归一到 [0, length) 的闭区间。
// 返回 ok=false 表示区间为空。
func normalizeRankRange(start, stop, length int) (int, int, bool) {
	if length == 0 {
		return 0, 0, false
	}
	if start < 0 {
		start += length
	}
	if stop < 0 {
		stop += length
	}
	if start < 0 {
		start = 0
	}
	if stop >= length {
		stop = length - 1
	}
	if start > stop || start >= length {
		return 0, 0, false
	}
	return start, stop, true
}

// writeZMembers 输出成员列表。
//
// withScores 的形态两种协议下不同：RESP2 是扁平交替数组，
// RESP3 是二元组数组且分值为 double 类型，交给 writeScoredMembers 统一处理。
func writeZMembers(conn redcon.Conn, members []ZMember, withScores bool) {
	if withScores {
		writeScoredMembers(conn, members)
		return
	}
	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulkString(m.Member)
	}
}

// zsetForRead 在读锁下取出有序集合，并处理过期与类型校验。
// 返回 nil 表示响应已写出，调用方应直接返回。
func (s *Server) zsetForRead(conn redcon.Conn, db *RedisDB, key string, empty func()) *SortedSet {
	if db.keyExpiredNowUnsafe(key) {
		empty()
		return nil
	}
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return nil
	}
	zset, ok := db.zsetVal(key)
	if !ok {
		empty()
		return nil
	}
	return zset
}

type zaddOptions struct {
	nx, xx, gt, lt bool
	ch, incr       bool
}

func (s *Server) cmdZAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError(errWrongArgs("ZADD"))
		return
	}
	var opts zaddOptions
	pairs := args[1:]
options:
	for len(pairs) > 0 {
		switch {
		case equalsIgnoreCase(pairs[0], "NX"):
			opts.nx = true
		case equalsIgnoreCase(pairs[0], "XX"):
			opts.xx = true
		case equalsIgnoreCase(pairs[0], "GT"):
			opts.gt = true
		case equalsIgnoreCase(pairs[0], "LT"):
			opts.lt = true
		case equalsIgnoreCase(pairs[0], "CH"):
			opts.ch = true
		case equalsIgnoreCase(pairs[0], "INCR"):
			opts.incr = true
		default:
			break options
		}
		pairs = pairs[1:]
	}
	switch {
	case len(pairs) == 0 || len(pairs)%2 != 0:
		conn.WriteError(errMsgSyntax)
	case opts.nx && opts.xx:
		conn.WriteError("ERR XX and NX options at the same time are not compatible")
	case (opts.gt && opts.lt) || (opts.nx && (opts.gt || opts.lt)):
		conn.WriteError("ERR GT, LT, and/or NX options at the same time are not compatible")
	case opts.incr && len(pairs) != 2:
		conn.WriteError("ERR INCR option supports a single increment-element pair")
	default:
		s.zadd(conn, tenant, db, args[0], pairs, opts)
	}
}

func (s *Server) cmdZIncrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("ZINCRBY"))
		return
	}
	s.zadd(conn, tenant, db, args[0], args[1:], zaddOptions{incr: true})
}

// changes 按首次生效的顺序保存每个成员的最终分值。CH 计每次变更，内存只计首次新增。
type zaddPlan struct {
	changes        []ZMember
	added, changed int
	charge         int64
	incrApplied    bool
	incrScore      float64
}

// plan 按参数顺序应用条件，重复成员要看到前一对参数的结果。复用已读过的
// pairs 空间，在全部校验和配额检查通过前不碰原集合的任一索引。
func (opts zaddOptions) plan(z *SortedSet, pairs []ZMember) (zaddPlan, string) {
	plan := zaddPlan{changes: pairs[:0]}
	positions := make(map[string]int, len(pairs))
	for _, pair := range pairs {
		pos, pending := positions[pair.Member]
		old, exists := z.Score(pair.Member)
		if pending {
			old, exists = plan.changes[pos].Score, true
		}
		if (opts.nx && exists) || (opts.xx && !exists) {
			continue
		}
		if opts.incr && exists {
			pair.Score += old
			if math.IsNaN(pair.Score) {
				return zaddPlan{}, "ERR resulting score is not a number (NaN)"
			}
		}
		if exists && ((opts.gt && pair.Score <= old) || (opts.lt && pair.Score >= old)) {
			continue
		}
		if opts.incr {
			// 无条件 INCR 0 仍返回分值，条件未通过才返回 null。
			plan.incrApplied, plan.incrScore = true, pair.Score
		}
		if exists && old == pair.Score {
			continue
		}
		if !exists {
			plan.added++
			plan.charge += zsetMemberSize(pair.Member)
		}
		plan.changed++
		if pending {
			plan.changes[pos] = pair
		} else {
			positions[pair.Member] = len(plan.changes)
			plan.changes = append(plan.changes, pair)
		}
	}
	return plan, ""
}

func (s *Server) zadd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, args []string, opts zaddOptions) {
	pairs := make([]ZMember, len(args)/2)
	for i := range pairs {
		score, ok := parseZScore(args[2*i])
		if !ok {
			conn.WriteError(errMsgNotFloat)
			return
		}
		pairs[i] = ZMember{Member: args[2*i+1], Score: score}
	}
	s.applyZAdd(conn, tenant, db, key, pairs, opts)
}

// GEOADD 的分值是已编码的坐标，与 ZADD 共用写前配额检查和绝对分值日志。
func (s *Server) applyZAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, pairs []ZMember, opts zaddOptions) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if tenant.writeStorageError(conn) {
		return
	}
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	z, exists := db.zsetVal(key)
	plan, msg := opts.plan(z, pairs)
	if msg != "" {
		conn.WriteError(msg)
		return
	}
	if plan.changed == 0 {
		suppressEffect(conn)
	} else {
		if !db.checkWriteRoomUnsafe(conn, db.newKeyBaseCharge(key)+plan.charge, key) {
			return
		}
		if !exists {
			z = NewSortedSet()
			db.setKeyTypeUnsafe(key, TypeZSet).obj = z
		}
		for _, m := range plan.changes {
			z.Add(m.Member, m.Score)
		}
		tenant.usedBytes += plan.charge
		if plan.added > 0 {
			tenant.blocking.signalReady(db.index, key, plan.added)
		}
		// 回放只写已裁决的绝对分值，无需再次做条件判断或浮点加法。
		if s.aof.Load() != nil {
			effect := make([]string, 1, 1+2*len(plan.changes))
			effect[0] = key
			for _, m := range plan.changes {
				effect = append(effect, formatScore(m.Score), m.Member)
			}
			recordEffect(conn, "ZADD", effect)
		}
	}
	switch {
	case opts.incr && !plan.incrApplied:
		conn.WriteNull()
	case opts.incr:
		writeDouble(conn, plan.incrScore)
	case opts.ch:
		conn.WriteInt(plan.changed)
	default:
		conn.WriteInt(plan.added)
	}
}

// cmdZRem 处理 ZREM 命令
func (s *Server) cmdZRem(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("ZREM"))
		return
	}
	key := args[0]
	members := args[1:]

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

	removed := 0
	var freedBytes int64
	for _, member := range members {
		if zset.Remove(member) {
			freedBytes += zsetMemberSize(member)
			removed++
		}
	}

	if zset.Len() == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
	tenant.usedBytes -= freedBytes
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	conn.WriteInt(removed)
}

// cmdZCard 处理 ZCARD 命令
func (s *Server) cmdZCard(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("ZCARD"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteInt(0) })
	if zset == nil {
		return
	}
	conn.WriteInt(zset.Len())
}

// cmdZScore 处理 ZSCORE 命令
func (s *Server) cmdZScore(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("ZSCORE"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteNull() })
	if zset == nil {
		return
	}
	score, ok := zset.Score(args[1])
	if !ok {
		conn.WriteNull()
		return
	}
	writeDouble(conn, score)
}

// cmdZCount 处理 ZCOUNT 命令
func (s *Server) cmdZCount(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("ZCOUNT"))
		return
	}
	min, ok := parseScoreBound(args[1])
	if !ok {
		conn.WriteError("ERR min or max is not a float")
		return
	}
	max, ok := parseScoreBound(args[2])
	if !ok {
		conn.WriteError("ERR min or max is not a float")
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteInt(0) })
	if zset == nil {
		return
	}
	conn.WriteInt(zset.CountInScoreRange(min, max))
}

// cmdZRank 处理 ZRANK 命令
func (s *Server) cmdZRank(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrank(conn, db, args, false)
}

// cmdZRevRank 处理 ZREVRANK 命令
func (s *Server) cmdZRevRank(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrank(conn, db, args, true)
}

func (s *Server) zrank(conn redcon.Conn, db *RedisDB, args []string, reverse bool) {
	if len(args) < 2 {
		name := "ZRANK"
		if reverse {
			name = "ZREVRANK"
		}
		conn.WriteError(errWrongArgs(name))
		return
	}
	withScore := len(args) == 3
	if len(args) > 3 || (withScore && !equalsIgnoreCase(args[2], "WITHSCORE")) {
		conn.WriteError(errMsgSyntax)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, args[0], conn.WriteNull)
	if zset == nil {
		return
	}
	rank, ok := zset.Rank(args[1], reverse)
	if !ok {
		conn.WriteNull()
		return
	}
	if withScore {
		score, _ := zset.Score(args[1])
		conn.WriteArray(2)
		conn.WriteInt(rank)
		writeDouble(conn, score)
		return
	}
	conn.WriteInt(rank)
}
