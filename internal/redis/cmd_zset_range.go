package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

type zrangeMode uint8

const (
	zrangeRank zrangeMode = iota
	zrangeScore
	zrangeLex
)

type zrangeSpec struct {
	mode                zrangeMode
	reverse, withScores bool
	offset, count       int
	start, stop         int
	minScore, maxScore  scoreBound
	minLex, maxLex      lexBound
}

// 排名和 LIMIT 使用 Redis 整数语法，拒绝 +1、01、-0 和越界值。
func zrangeIntPair(a, b string) (int, int, bool) {
	x, errX := strconv.Atoi(a)
	y, errY := strconv.Atoi(b)
	return x, y, errX == nil && errY == nil && strconv.Itoa(x) == a && strconv.Itoa(y) == b
}

// parseZRange 的参数统一从源键开始。旧命令固定模式及方向，只有 ZRANGE
// 和 ZRANGESTORE 可以通过选项选择模式。先检查全部选项，再解释端点。
func parseZRange(name string, args []string) (zrangeSpec, string) {
	spec := zrangeSpec{count: -1}
	if len(args) < 3 {
		return spec, errWrongArgs(name)
	}
	flexible := name == "ZRANGE" || name == "ZRANGESTORE"
	switch name {
	case "ZRANGEBYSCORE", "ZREVRANGEBYSCORE":
		spec.mode = zrangeScore
	case "ZRANGEBYLEX", "ZREVRANGEBYLEX":
		spec.mode = zrangeLex
	}
	spec.reverse = name == "ZREVRANGE" || name == "ZREVRANGEBYSCORE" || name == "ZREVRANGEBYLEX"
	hasLimit := false
	for i := 3; i < len(args); i++ {
		switch {
		case flexible && spec.mode == zrangeRank && equalsIgnoreCase(args[i], "BYSCORE"):
			spec.mode = zrangeScore
		case flexible && spec.mode == zrangeRank && equalsIgnoreCase(args[i], "BYLEX"):
			spec.mode = zrangeLex
		case flexible && !spec.reverse && equalsIgnoreCase(args[i], "REV"):
			spec.reverse = true
		case name != "ZRANGESTORE" && equalsIgnoreCase(args[i], "WITHSCORES"):
			spec.withScores = true
		case equalsIgnoreCase(args[i], "LIMIT") && i+2 < len(args):
			var ok bool
			spec.offset, spec.count, ok = zrangeIntPair(args[i+1], args[i+2])
			if !ok {
				return spec, errMsgNotInteger
			}
			hasLimit = true
			i += 2
		default:
			return spec, errMsgSyntax
		}
	}
	if hasLimit && spec.mode == zrangeRank {
		return spec, "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"
	}
	if spec.withScores && spec.mode == zrangeLex {
		return spec, "ERR syntax error, WITHSCORES not supported in combination with BYLEX"
	}

	lo, hi := args[1], args[2]
	if spec.reverse && spec.mode != zrangeRank {
		lo, hi = hi, lo
	}
	var ok, okHigh bool
	switch spec.mode {
	case zrangeRank:
		spec.start, spec.stop, ok = zrangeIntPair(lo, hi)
		if !ok {
			return spec, errMsgNotInteger
		}
	case zrangeScore:
		spec.minScore, ok = parseScoreBound(lo)
		spec.maxScore, okHigh = parseScoreBound(hi)
		if !ok || !okHigh {
			return spec, "ERR min or max is not a float"
		}
	case zrangeLex:
		spec.minLex, ok = parseLexBound(lo)
		spec.maxLex, okHigh = parseLexBound(hi)
		if !ok || !okHigh {
			return spec, "ERR min or max not valid string range item"
		}
	}
	return spec, ""
}

func (spec zrangeSpec) members(z *SortedSet) []ZMember {
	switch spec.mode {
	case zrangeScore:
		return z.RangeByScore(spec.minScore, spec.maxScore, spec.offset, spec.count, spec.reverse)
	case zrangeLex:
		return z.rangeByLex(spec.minLex, spec.maxLex, spec.offset, spec.count, spec.reverse)
	default:
		start, stop, ok := normalizeRankRange(spec.start, spec.stop, z.Len())
		if !ok {
			return nil
		}
		return z.RangeByRank(start, stop, spec.reverse)
	}
}

// rangeByLex 在树上按指定方向遍历，LIMIT 满足后立即停止。Redis 的字典序
// 查询要求成员同分；分值不同时仍沿用原有的逐项过滤行为。
func (z *SortedSet) rangeByLex(min, max lexBound, offset, count int, reverse bool) []ZMember {
	if offset < 0 || offset >= z.Len() || count == 0 || min.max || max.min {
		return nil
	}
	first := z.tree.Min().(ZMember)
	last := z.tree.Max().(ZMember)
	sameScore := first.Score == last.Score
	var pivot interface{}
	if sameScore {
		if reverse && !max.max {
			pivot = ZMember{Member: max.value, Score: last.Score}
		} else if !reverse && !min.min {
			pivot = ZMember{Member: min.value, Score: first.Score}
		}
	}
	var result []ZMember
	collect := func(item interface{}) bool {
		m := item.(ZMember)
		if !min.acceptsLow(m.Member) {
			return !sameScore || !reverse
		}
		if !max.acceptsHigh(m.Member) {
			return !sameScore || reverse
		}
		if offset > 0 {
			offset--
			return true
		}
		result = append(result, m)
		return count < 0 || len(result) < count
	}
	if reverse {
		z.tree.Descend(pivot, collect)
	} else {
		z.tree.Ascend(pivot, collect)
	}
	return result
}

func (s *Server) zrange(conn redcon.Conn, db *RedisDB, name string, args []string) {
	spec, msg := parseZRange(name, args)
	if msg != "" {
		conn.WriteError(msg)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	z := s.zsetForRead(conn, db, args[0], func() { conn.WriteArray(0) })
	if z != nil {
		writeZMembers(conn, spec.members(z), spec.withScores)
	}
}

func (s *Server) cmdZRange(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrange(conn, db, "ZRANGE", args)
}

func (s *Server) cmdZRevRange(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrange(conn, db, "ZREVRANGE", args)
}

func (s *Server) cmdZRangeByScore(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrange(conn, db, "ZRANGEBYSCORE", args)
}

func (s *Server) cmdZRevRangeByScore(conn redcon.Conn, db *RedisDB, args []string) {
	s.zrange(conn, db, "ZREVRANGEBYSCORE", args)
}
