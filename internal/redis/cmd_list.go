package redis

import (
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// cmdLPush 处理 LPUSH 命令
func (s *Server) cmdLPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'LPUSH' command")
		return
	}

	key := args[0]
	values := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, exists := db.listKeys[key]

	// 计算内存变化
	var totalDelta int64
	for _, val := range values {
		totalDelta += int64(len(val))
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit.Load() {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	newList := make([]string, 0, len(values)+len(list))
	for i := len(values) - 1; i >= 0; i-- {
		newList = append(newList, values[i])
	}
	newList = append(newList, list...)
	db.listKeys[key] = newList
	if !exists {
		db.setKeyTypeUnsafe(key, TypeList)
	}
	tenant.usedBytes += totalDelta

	conn.WriteInt(len(newList))
}

// cmdRPush 处理 RPUSH 命令
func (s *Server) cmdRPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'RPUSH' command")
		return
	}

	key := args[0]
	values := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, exists := db.listKeys[key]

	// 计算内存变化
	var totalDelta int64
	for _, val := range values {
		totalDelta += int64(len(val))
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit.Load() {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	// 从尾部插入
	list = append(list, values...)
	db.listKeys[key] = list
	if !exists {
		db.setKeyTypeUnsafe(key, TypeList)
	}
	tenant.usedBytes += totalDelta

	conn.WriteInt(len(list))
}

// cmdLPop 处理 LPOP 命令
func (s *Server) cmdLPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'LPOP' command")
		return
	}

	key := args[0]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)

	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, ok := db.listKeys[key]
	if !ok || len(list) == 0 {
		conn.WriteNull()
		return
	}

	val := list[0]
	list = list[1:]
	db.listKeys[key] = list

	if len(list) == 0 {
		delete(db.listKeys, key)
		db.dropEmptyCollectionUnsafe(key)
	}

	tenant.usedBytes -= int64(len(val))
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteBulkString(val)
}

// cmdRPop 处理 RPOP 命令
func (s *Server) cmdRPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'RPOP' command")
		return
	}

	key := args[0]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)

	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, ok := db.listKeys[key]
	if !ok || len(list) == 0 {
		conn.WriteNull()
		return
	}

	val := list[len(list)-1]
	list = list[:len(list)-1]
	db.listKeys[key] = list

	if len(list) == 0 {
		delete(db.listKeys, key)
		db.dropEmptyCollectionUnsafe(key)
	}

	tenant.usedBytes -= int64(len(val))
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteBulkString(val)
}

// cmdLRange 处理 LRANGE 命令
func (s *Server) cmdLRange(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'LRANGE' command")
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

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		conn.WriteArray(0)
		return
	}

	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, ok := db.listKeys[key]
	if !ok {
		conn.WriteArray(0)
		return
	}

	// 处理负数索引
	length := len(list)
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

	result := list[start : stop+1]
	conn.WriteArray(len(result))
	for _, val := range result {
		conn.WriteBulkString(val)
	}
}

// cmdLLen 处理 LLEN 命令
func (s *Server) cmdLLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'LLEN' command")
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

	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	list, ok := db.listKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(list))
}
