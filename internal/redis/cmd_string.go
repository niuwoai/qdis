package redis

import (
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// cmdGet 处理 GET 命令
func (s *Server) cmdGet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'GET' command")
		return
	}

	key := args[0]
	if db.CheckAndDeleteExpired(key) {
		conn.WriteNull()
		return
	}
	db.tenant.mu.RLock()
	val, ok := db.stringKeys[key]
	db.tenant.mu.RUnlock()
	if !ok {
		conn.WriteNull()
		return
	}
	conn.WriteBulkString(val)
}

// cmdSet 处理 SET 命令
func (s *Server) cmdSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SET' command")
		return
	}

	key := args[0]
	value := args[1]

	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()

	oldSize := db.estimateKeyMemoryUnsafe(key)
	newSize := tenant.EstimateMemory(key, value)
	if tenant.usedBytes+newSize-oldSize > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	if _, exists := db.keys[key]; exists {
		db.deleteKeyUnsafe(key)
	}
	db.keys[key] = "string"
	db.stringKeys[key] = value
	db.tenant.usedBytes += newSize
	conn.WriteString("OK")
}

// cmdDel 处理 DEL 命令
func (s *Server) cmdDel(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'DEL' command")
		return
	}
	deleted := 0
	for _, key := range args {
		if db.DeleteKey(key) {
			deleted++
		}
	}
	conn.WriteInt(deleted)
}

// cmdIncr 处理 INCR 命令
func (s *Server) cmdIncr(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'INCR' command")
		return
	}
	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	var val int64
	var exists bool
	if strVal, ok := db.stringKeys[key]; ok {
		var err error
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}
	val++
	newVal := strconv.FormatInt(val, 10)
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, db.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize
	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	db.keys[key] = "string"
	db.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize
	conn.WriteInt(int(val))
}

// cmdIncrBy 处理 INCRBY 命令
func (s *Server) cmdIncrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'INCRBY' command")
		return
	}
	key := args[0]
	incr, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	var val int64
	var exists bool
	if strVal, ok := db.stringKeys[key]; ok {
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}
	val += incr
	newVal := strconv.FormatInt(val, 10)
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, db.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize
	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	db.keys[key] = "string"
	db.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize
	conn.WriteInt(int(val))
}

// cmdDecr 处理 DECR 命令
func (s *Server) cmdDecr(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'DECR' command")
		return
	}
	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	var val int64
	var exists bool
	if strVal, ok := db.stringKeys[key]; ok {
		var err error
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}
	val--
	newVal := strconv.FormatInt(val, 10)
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, db.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize
	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	db.keys[key] = "string"
	db.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize
	conn.WriteInt(int(val))
}

// cmdDecrBy 处理 DECRBY 命令
func (s *Server) cmdDecrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'DECRBY' command")
		return
	}
	key := args[0]
	decr, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	var val int64
	var exists bool
	if strVal, ok := db.stringKeys[key]; ok {
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}
	val -= decr
	newVal := strconv.FormatInt(val, 10)
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, db.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize
	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	db.keys[key] = "string"
	db.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize
	conn.WriteInt(int(val))
}

// cmdMGet 处理 MGET 命令
func (s *Server) cmdMGet(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'MGET' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	now := time.Now()
	conn.WriteArray(len(args))
	for _, key := range args {
		if db.isKeyExpiredUnsafe(key, now) {
			conn.WriteNull()
			continue
		}
		if val, ok := db.stringKeys[key]; ok {
			conn.WriteBulkString(val)
		} else {
			conn.WriteNull()
		}
	}
}

// cmdMSet 处理 MSET 命令
func (s *Server) cmdMSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 || len(args)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'MSET' command")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	updates := make(map[string]string)
	for i := 0; i < len(args); i += 2 {
		updates[args[i]] = args[i+1]
	}
	var totalDelta int64
	for key, value := range updates {
		oldSize := db.estimateKeyMemoryUnsafe(key)
		newSize := tenant.EstimateMemory(key, value)
		totalDelta += newSize - oldSize
	}
	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}
	for key, value := range updates {
		if _, exists := db.keys[key]; exists {
			db.deleteKeyUnsafe(key)
		}
		db.keys[key] = "string"
		db.stringKeys[key] = value
		tenant.usedBytes += tenant.EstimateMemory(key, value)
	}
	conn.WriteString("OK")
}
