package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// cmdHGet 处理 HGET 命令
func (s *Server) cmdHGet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'HGET' command")
		return
	}

	key := args[0]
	field := args[1]

	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteNull()
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	hash, ok := tenant.hashKeys[key]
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
func (s *Server) cmdHSet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 3 || len(args)%2 != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HSET' command")
		return
	}

	key := args[0]
	pairs := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	// 检查 key 类型
	if typ, exists := tenant.keys[key]; exists && typ != "hash" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 初始化 hash
	if _, ok := tenant.hashKeys[key]; !ok {
		tenant.hashKeys[key] = make(map[string]string)
		tenant.keys[key] = "hash"
	}

	hash := tenant.hashKeys[key]
	added := 0

	// 计算内存变化
	var totalDelta int64
	for i := 0; i < len(pairs); i += 2 {
		field := pairs[i]
		value := pairs[i+1]

		oldSize := int64(0)
		if oldVal, exists := hash[field]; exists {
			oldSize = int64(len(field) + len(oldVal))
		}
		newSize := int64(len(field) + len(value))
		totalDelta += newSize - oldSize

		if _, exists := hash[field]; !exists {
			added++
		}
		hash[field] = value
	}

	// 检查内存限制
	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdHGetAll 处理 HGETALL 命令
func (s *Server) cmdHGetAll(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'HGETALL' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteArray(0)
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	hash, ok := tenant.hashKeys[key]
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
func (s *Server) cmdHDel(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'HDEL' command")
		return
	}

	key := args[0]
	fields := args[1:]

	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteInt(0)
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	hash, ok := tenant.hashKeys[key]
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
		delete(tenant.hashKeys, key)
		delete(tenant.keys, key)
	}

	tenant.usedBytes -= freedBytes
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteInt(deleted)
}

// cmdHIncrBy 处理 HINCRBY 命令
func (s *Server) cmdHIncrBy(conn redcon.Conn, tenant *TenantStore, args []string) {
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

	// 检查 key 类型
	if typ, exists := tenant.keys[key]; exists && typ != "hash" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 初始化 hash
	if _, ok := tenant.hashKeys[key]; !ok {
		tenant.hashKeys[key] = make(map[string]string)
		tenant.keys[key] = "hash"
	}

	hash := tenant.hashKeys[key]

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

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	hash[field] = newVal
	tenant.usedBytes += delta

	conn.WriteInt(int(val))
}
