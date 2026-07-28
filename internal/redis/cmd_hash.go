package redis

import (
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// cmdHGet 处理 HGET 命令
func (s *Server) cmdHGet(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'HGET' command")
		return
	}
	key := args[0]
	field := args[1]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteNull()
		return
	}
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, ok := db.hashKeys[key]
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
		conn.WriteError("ERR wrong number of arguments for 'HSET' command")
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
	hash, exists := db.hashKeys[key]
	if !exists {
		hash = make(map[string]string)
	}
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
			oldSize = int64(len(field) + len(oldVal))
		}
		newSize := int64(len(field) + len(value))
		totalDelta += newSize - oldSize

		if _, exists := hash[field]; !exists {
			added++
		}
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit.Load() {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	for field, value := range updates {
		hash[field] = value
	}
	if !exists {
		db.hashKeys[key] = hash
		db.setKeyTypeUnsafe(key, TypeHash)
	}
	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdHGetAll 处理 HGETALL 命令
func (s *Server) cmdHGetAll(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HGETALL' command")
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
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	hash, ok := db.hashKeys[key]
	if !ok {
		conn.WriteArray(0)
		return
	}

	conn.WriteArray(len(hash) * 2)
	for field, value := range hash {
		conn.WriteBulkString(field)
		conn.WriteBulkString(value)
	}
}

// cmdHDel 处理 HDEL 命令
func (s *Server) cmdHDel(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'HDEL' command")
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
	hash, ok := db.hashKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	deleted := 0
	var freedBytes int64
	for _, field := range fields {
		if val, exists := hash[field]; exists {
			freedBytes += int64(len(field) + len(val))
			delete(hash, field)
			deleted++
		}
	}

	if len(hash) == 0 {
		delete(db.hashKeys, key)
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
		conn.WriteError("ERR wrong number of arguments for 'HINCRBY' command")
		return
	}
	key := args[0]
	field := args[1]
	incr, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeHash) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if _, ok := db.hashKeys[key]; !ok {
		db.hashKeys[key] = make(map[string]string)
		db.setKeyTypeUnsafe(key, TypeHash)
	}
	hash := db.hashKeys[key]

	var val int64
	if strVal, exists := hash[field]; exists {
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR hash value is not an integer")
			return
		}
	}

	val += incr
	newVal := strconv.FormatInt(val, 10)

	// 计算内存变化
	oldSize := int64(0)
	if oldVal, exists := hash[field]; exists {
		oldSize = int64(len(field) + len(oldVal))
	}
	newSize := int64(len(field) + len(newVal))
	delta := newSize - oldSize

	if tenant.usedBytes+delta > tenant.memoryLimit.Load() {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	hash[field] = newVal
	tenant.usedBytes += delta

	conn.WriteInt(int(val))
}
