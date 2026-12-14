package redis

import (
	"github.com/tidwall/redcon"
)

// cmdSAdd 处理 SADD 命令
func (s *Server) cmdSAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("SADD"))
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

	set, exists := db.setVal(key)
	// 新集合会直接接管去重结果，容量随唯一成员数量增长。
	uniqueMembers := make(map[string]struct{})
	for _, member := range members {
		uniqueMembers[member] = struct{}{}
	}

	// 计算内存变化
	added := 0
	var totalDelta int64
	for member := range uniqueMembers {
		if _, exists := set[member]; exists {
			delete(uniqueMembers, member)
			continue
		}
		totalDelta += setMemberSize(member)
		added++
	}

	if added == 0 {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	totalDelta += setScanOverhead(len(set)+added) - setScanOverhead(len(set))
	if !tenant.hasRoomExceptUnsafe(db.newKeyBaseCharge(key)+totalDelta, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	if !exists {
		db.setKeyTypeUnsafe(key, TypeSet).setObject(uniqueMembers)
	} else {
		idx := db.entries[key].setIndex()
		for member := range uniqueMembers {
			idx.insert(member, struct{}{})
		}
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdSRem 处理 SREM 命令
func (s *Server) cmdSRem(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("SREM"))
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

	set, ok := db.setVal(key)
	if !ok {
		conn.WriteInt(0)
		return
	}

	removed := 0
	var freedBytes int64
	idx := db.entries[key].setIndex()
	for _, member := range members {
		if _, exists := set[member]; exists {
			freedBytes += setMemberSize(member)
			idx.remove(member)
			removed++
		}
	}

	freedBytes += setScanOverhead(len(set)+removed) - setScanOverhead(len(set))
	if len(set) == 0 {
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
		conn.WriteError(errWrongArgs("SMEMBERS"))
		return
	}

	key := args[0]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		writeSetLen(conn, 0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setVal(key)
	if !ok {
		writeSetLen(conn, 0)
		return
	}

	members := make([]string, 0, len(set))
	for member := range set {
		members = append(members, member)
	}

	// RESP3 下是 set 类型（~），RESP2 下是普通数组
	writeSetLen(conn, len(members))
	for _, member := range members {
		conn.WriteBulkString(member)
	}
}

// cmdSIsMember 处理 SISMEMBER 命令
func (s *Server) cmdSIsMember(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("SISMEMBER"))
		return
	}

	key := args[0]
	member := args[1]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteInt(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setVal(key)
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
		conn.WriteError(errWrongArgs("SCARD"))
		return
	}

	key := args[0]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteInt(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeSet) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	set, ok := db.setVal(key)
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(set))
}
