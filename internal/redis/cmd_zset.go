package redis

import (
	"sort"
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// cmdZAdd 处理 ZADD 命令
func (s *Server) cmdZAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 || len(args)%2 != 1 {
		conn.WriteError("ERR wrong number of arguments for 'ZADD' command")
		return
	}

	key := args[0]
	pairs := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	zset, exists := db.sortedsetKeys[key]
	if !exists {
		zset = make(SortedSet)
	}
	added := 0
	parsed := make(map[string]float64)

	for i := 0; i < len(pairs); i += 2 {
		score, err := strconv.ParseFloat(pairs[i], 64)
		if err != nil {
			conn.WriteError("ERR value is not a valid float")
			return
		}
		member := pairs[i+1]
		parsed[member] = score
	}

	// 计算内存变化
	var totalDelta int64
	for member := range parsed {
		oldSize := int64(0)
		if _, exists := zset[member]; exists {
			oldSize = int64(len(member) + 8) // member + float64
		}
		newSize := int64(len(member) + 8)
		totalDelta += newSize - oldSize

		if _, exists := zset[member]; !exists {
			added++
		}
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit.Load() {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	for member, score := range parsed {
		zset[member] = score
	}
	if !exists {
		db.sortedsetKeys[key] = zset
		db.setKeyTypeUnsafe(key, TypeZSet)
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdZRange 处理 ZRANGE 命令
func (s *Server) cmdZRange(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'ZRANGE' command")
		return
	}

	key := args[0]
	start, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}

	stop, err := strconv.Atoi(args[2])
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}

	withScores := false
	if len(args) >= 4 && args[3] == "WITHSCORES" {
		withScores = true
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteArray(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	zset, ok := db.sortedsetKeys[key]
	if !ok {
		conn.WriteArray(0)
		return
	}

	// 转换为切片并排序
	type memberScore struct {
		member string
		score  float64
	}
	members := make([]memberScore, 0, len(zset))
	for member, score := range zset {
		members = append(members, memberScore{member: member, score: score})
	}

	sort.Slice(members, func(i, j int) bool {
		if members[i].score == members[j].score {
			return members[i].member < members[j].member
		}
		return members[i].score < members[j].score
	})

	// 处理负数索引
	length := len(members)
	if start < 0 {
		start = length + start
	}
	if stop < 0 {
		stop = length + stop
	}

	if start < 0 {
		start = 0
	}
	if start >= length {
		conn.WriteArray(0)
		return
	}
	if stop >= length {
		stop = length - 1
	}
	if start > stop {
		conn.WriteArray(0)
		return
	}

	result := members[start : stop+1]
	if withScores {
		conn.WriteArray(len(result) * 2)
		for _, m := range result {
			conn.WriteBulkString(m.member)
			conn.WriteBulkString(strconv.FormatFloat(m.score, 'g', -1, 64))
		}
	} else {
		conn.WriteArray(len(result))
		for _, m := range result {
			conn.WriteBulkString(m.member)
		}
	}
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
		if _, exists := zset[member]; exists {
			freedBytes += int64(len(member) + 8) // member + float64
			delete(zset, member)
			removed++
		}
	}

	if len(zset) == 0 {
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

	key := args[0]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteInt(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeZSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	zset, ok := db.sortedsetKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(zset))
}
