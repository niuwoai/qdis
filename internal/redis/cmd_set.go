package redis

import (
	"time"

	"github.com/tidwall/redcon"
)

// cmdSAdd 处理 SADD 命令
func (s *Server) cmdSAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SADD' command")
		return
	}

	key := args[0]
	members := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, exists := db.setKeys[key]
	if !exists {
		set = make(map[string]struct{})
	}
	uniqueMembers := make(map[string]struct{}, len(members))
	for _, member := range members {
		uniqueMembers[member] = struct{}{}
	}

	// 计算内存变化
	added := 0
	var totalDelta int64
	for member := range uniqueMembers {
		if _, exists := set[member]; !exists {
			totalDelta += setMemberSize(member)
			added++
		}
	}

	if !tenant.hasRoomUnsafe(db.newKeyBaseCharge(key) + totalDelta) {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	for member := range uniqueMembers {
		set[member] = struct{}{}
	}
	if !exists {
		db.setKeys[key] = set
		db.setKeyTypeUnsafe(key, TypeSet)
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdSRem 处理 SREM 命令
func (s *Server) cmdSRem(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SREM' command")
		return
	}

	key := args[0]
	members := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	removed := 0
	var freedBytes int64
	for _, member := range members {
		if _, exists := set[member]; exists {
			freedBytes += setMemberSize(member)
			delete(set, member)
			removed++
		}
	}

	if len(set) == 0 {
		delete(db.setKeys, key)
		db.dropEmptyCollectionUnsafe(key)
	}

	tenant.usedBytes -= freedBytes
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteInt(removed)
}

// cmdSMembers 处理 SMEMBERS 命令
func (s *Server) cmdSMembers(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'SMEMBERS' command")
		return
	}

	key := args[0]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteArray(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setKeys[key]
	if !ok {
		conn.WriteArray(0)
		return
	}

	members := make([]string, 0, len(set))
	for member := range set {
		members = append(members, member)
	}

	conn.WriteArray(len(members))
	for _, member := range members {
		conn.WriteBulkString(member)
	}
}

// cmdSIsMember 处理 SISMEMBER 命令
func (s *Server) cmdSIsMember(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'SISMEMBER' command")
		return
	}

	key := args[0]
	member := args[1]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteInt(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	if _, exists := set[member]; exists {
		conn.WriteInt(1)
	} else {
		conn.WriteInt(0)
	}
}

// cmdSCard 处理 SCARD 命令
func (s *Server) cmdSCard(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'SCARD' command")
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

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(set))
}
