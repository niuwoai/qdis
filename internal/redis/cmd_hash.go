package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// cmdHGet 处理 HGET 命令
func (s *Server) cmdHGet(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("HGET"))
		return
	}
	key := args[0]
	field := args[1]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteNull()
		return
	}
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, ok := db.hashVal(key)
	if !ok {
		conn.WriteNull()
		return
	}

	val, ok := hash[field]
	if !ok {
		conn.WriteNull()
		return
	}

	conn.WriteBulkString(val)
}

// cmdHSet 处理 HSET 命令
func (s *Server) cmdHSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 || len(args)%2 != 1 {
		conn.WriteError(errWrongArgs("HSET"))
		return
	}
	key := args[0]
	pairs := args[1:]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, exists := db.hashVal(key)
	updates := make(map[string]string)
	for i := 0; i < len(pairs); i += 2 {
		updates[pairs[i]] = pairs[i+1]
	}

	// 计算内存变化
	added := 0
	var totalDelta int64
	for field, value := range updates {
		oldSize := int64(0)
		if oldVal, exists := hash[field]; exists {
			oldSize = hashFieldSize(field, oldVal)
		} else {
			added++
		}
		totalDelta += hashFieldSize(field, value) - oldSize
	}

	if !tenant.hasRoomExceptUnsafe(db.newKeyBaseCharge(key)+totalDelta, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if !exists {
		db.setKeyTypeUnsafe(key, TypeHash).setObject(updates)
	} else {
		idx := db.entries[key].hashIndex()
		for field, value := range updates {
			idx.put(field, value)
		}
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdHGetAll 处理 HGETALL 命令
func (s *Server) cmdHGetAll(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("HGETALL"))
		return
	}
	key := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		writeMapLen(conn, 0)
		return
	}
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, ok := db.hashVal(key)
	if !ok {
		writeMapLen(conn, 0)
		return
	}

	// RESP3 下是 map 类型，RESP2 下退化成扁平的键值数组
	writeMapLen(conn, len(hash))
	for field, value := range hash {
		conn.WriteBulkString(field)
		conn.WriteBulkString(value)
	}
}

// cmdHDel 处理 HDEL 命令
func (s *Server) cmdHDel(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("HDEL"))
		return
	}
	key := args[0]
	fields := args[1:]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, ok := db.hashVal(key)
	if !ok {
		conn.WriteInt(0)
		return
	}

	deleted := 0
	var freedBytes int64
	idx := db.entries[key].hashIndex()
	for _, field := range fields {
		if val, exists := hash[field]; exists {
			freedBytes += hashFieldSize(field, val)
			idx.remove(field)
			deleted++
		}
	}

	if len(hash) == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
	tenant.usedBytes -= freedBytes
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteInt(deleted)
}

// cmdHIncrBy 处理 HINCRBY 命令
func (s *Server) cmdHIncrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("HINCRBY"))
		return
	}
	key := args[0]
	field := args[1]
	incr, valid := parseCommandInt64(conn, args[2])
	if !valid {
		conn.WriteError(errMsgNotInteger)
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if tenant.writeStorageError(conn) {
		return
	}
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, _ := db.hashVal(key)
	var val, oldSize int64
	if old, ok := hash[field]; ok {
		val, valid = parseCommandInt64(conn, old)
		if !valid {
			conn.WriteError("ERR hash value is not an integer")
			return
		}
		oldSize = hashFieldSize(field, old)
	}
	val, ok := checkedAddInt64(val, incr)
	if !ok {
		conn.WriteError(errMsgCounterOverflow)
		return
	}
	newVal := strconv.FormatInt(val, 10)
	delta := hashFieldSize(field, newVal) - oldSize
	if !db.checkWriteRoomUnsafe(conn, db.newKeyBaseCharge(key)+delta, key) {
		return
	}
	// 只有新键和字段的全部开销都通过预检后才登记，拒绝时不留下空哈希。
	db.putHashFieldUnsafe(key, field, newVal)
	tenant.usedBytes += delta
	conn.WriteInt64(val)
}
