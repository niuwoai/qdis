package redis

import (
	"strconv"
	"strings"
	"time"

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

// writeZMembers 输出成员列表，withScores 时按 member/score 交替输出。
func writeZMembers(conn redcon.Conn, members []ZMember, withScores bool) {
	if withScores {
		conn.WriteArray(len(members) * 2)
		for _, m := range members {
			conn.WriteBulkString(m.Member)
			conn.WriteBulkString(formatScore(m.Score))
		}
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
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		empty()
		return nil
	}
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return nil
	}
	zset, ok := db.sortedsetKeys[key]
	if !ok {
		empty()
		return nil
	}
	return zset
}

// cmdZAdd 处理 ZADD 命令
func (s *Server) cmdZAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 || len(args)%2 != 1 {
		conn.WriteError("ERR wrong number of arguments for 'ZADD' command")
		return
	}

	key := args[0]
	pairs := args[1:]

	// 先整体解析：任何一个分值非法都不应留下部分写入
	parsed := make([]ZMember, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		score, err := strconv.ParseFloat(pairs[i], 64)
		if err != nil {
			conn.WriteError("ERR value is not a valid float")
			return
		}
		parsed = append(parsed, ZMember{Member: pairs[i+1], Score: score})
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	zset, exists := db.sortedsetKeys[key]
	if !exists {
		zset = NewSortedSet()
	}

	var totalDelta int64
	for _, m := range parsed {
		if _, has := zset.Score(m.Member); !has {
			totalDelta += int64(len(m.Member)) + 8 // 成员名 + float64 分值
		}
	}
	if tenant.usedBytes+totalDelta > tenant.memoryLimit.Load() {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	added := 0
	for _, m := range parsed {
		if zset.Add(m.Member, m.Score) {
			added++
		}
	}
	if !exists {
		db.sortedsetKeys[key] = zset
		db.setKeyTypeUnsafe(key, TypeZSet)
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdZRange 处理 ZRANGE 命令（支持 WITHSCORES 与 REV）
func (s *Server) cmdZRange(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrangeByRank(conn, db, args, false)
}

// cmdZRevRange 处理 ZREVRANGE 命令
func (s *Server) cmdZRevRange(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrangeByRank(conn, db, args, true)
}

func (s *Server) zrangeByRank(conn redcon.Conn, db *RedisDB, args []string, reverse bool) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZRANGE' command")
		return
	}
	key := args[0]
	start, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	stop, err := strconv.Atoi(args[2])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}

	withScores := false
	for _, opt := range args[3:] {
		switch strings.ToUpper(opt) {
		case "WITHSCORES":
			withScores = true
		case "REV":
			reverse = true
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, key, func() { conn.WriteArray(0) })
	if zset == nil {
		return
	}

	start, stop, ok := normalizeRankRange(start, stop, zset.Len())
	if !ok {
		conn.WriteArray(0)
		return
	}
	writeZMembers(conn, zset.RangeByRank(start, stop, reverse), withScores)
}

// cmdZRangeByScore 处理 ZRANGEBYSCORE 命令
func (s *Server) cmdZRangeByScore(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrangeByScore(conn, db, args, false)
}

// cmdZRevRangeByScore 处理 ZREVRANGEBYSCORE 命令（区间参数为 max min）
func (s *Server) cmdZRevRangeByScore(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrangeByScore(conn, db, args, true)
}

func (s *Server) zrangeByScore(conn redcon.Conn, db *RedisDB, args []string, reverse bool) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZRANGEBYSCORE' command")
		return
	}
	key := args[0]

	// ZREVRANGEBYSCORE 的区间参数是 max 在前
	loArg, hiArg := args[1], args[2]
	if reverse {
		loArg, hiArg = hiArg, loArg
	}
	min, ok := parseScoreBound(loArg)
	if !ok {
		conn.WriteError("ERR min or max is not a float")
		return
	}
	max, ok := parseScoreBound(hiArg)
	if !ok {
		conn.WriteError("ERR min or max is not a float")
		return
	}

	withScores := false
	offset, count := 0, -1
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				conn.WriteError(errMsgSyntax)
				return
			}
			var err error
			if offset, err = strconv.Atoi(args[i+1]); err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			if count, err = strconv.Atoi(args[i+2]); err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			if offset < 0 {
				offset = 0
			}
			i += 2
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, key, func() { conn.WriteArray(0) })
	if zset == nil {
		return
	}
	writeZMembers(conn, zset.RangeByScore(min, max, offset, count, reverse), withScores)
}

// cmdZRem 处理 ZREM 命令
func (s *Server) cmdZRem(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'ZREM' command")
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
	zset, ok := db.sortedsetKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	removed := 0
	var freedBytes int64
	for _, member := range members {
		if zset.Remove(member) {
			freedBytes += int64(len(member)) + 8
			removed++
		}
	}

	if zset.Len() == 0 {
		delete(db.sortedsetKeys, key)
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
		conn.WriteError("ERR wrong number of arguments for 'ZCARD' command")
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
		conn.WriteError("ERR wrong number of arguments for 'ZSCORE' command")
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
	conn.WriteBulkString(formatScore(score))
}

// cmdZCount 处理 ZCOUNT 命令
func (s *Server) cmdZCount(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZCOUNT' command")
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
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'ZRANK' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	zset := s.zsetForRead(conn, db, args[0], func() { conn.WriteNull() })
	if zset == nil {
		return
	}
	rank, ok := zset.Rank(args[1], reverse)
	if !ok {
		conn.WriteNull()
		return
	}
	conn.WriteInt(rank)
}

// cmdZIncrBy 处理 ZINCRBY 命令
func (s *Server) cmdZIncrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZINCRBY' command")
		return
	}
	key, member := args[0], args[2]
	delta, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		conn.WriteError("ERR value is not a valid float")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	zset, exists := db.sortedsetKeys[key]
	if !exists {
		zset = NewSortedSet()
	}

	current, has := zset.Score(member)
	if !has {
		if tenant.usedBytes+int64(len(member))+8 > tenant.memoryLimit.Load() {
			conn.WriteError(errMsgMemoryLimit)
			return
		}
		tenant.usedBytes += int64(len(member)) + 8
	}

	newScore := current + delta
	zset.Add(member, newScore)
	if !exists {
		db.sortedsetKeys[key] = zset
		db.setKeyTypeUnsafe(key, TypeZSet)
	}
	conn.WriteBulkString(formatScore(newScore))
}
