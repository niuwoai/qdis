package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// cmdGet 处理 GET 命令
func (s *Server) cmdGet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'GET' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteNull()
		return
	}
	
	tenant.mu.RLock()
	val, ok := tenant.stringKeys[key]
	tenant.mu.RUnlock()

	if !ok {
		conn.WriteNull()
		return
	}

	conn.WriteBulkString(val)
}

// cmdSet 处理 SET 命令
func (s *Server) cmdSet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SET' command")
		return
	}

	key := args[0]
	value := args[1]

	// 检查内存限制
	oldSize := int64(0)
	tenant.mu.RLock()
	if oldVal, exists := tenant.stringKeys[key]; exists {
		oldSize = tenant.EstimateMemory(key, oldVal)
	}
	tenant.mu.RUnlock()

	newSize := tenant.EstimateMemory(key, value)
	delta := newSize - oldSize

	if err := tenant.CheckMemory(delta); err != nil {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.mu.Lock()
	// 如果 key 已存在且类型不同，先删除旧数据
	if oldTyp, exists := tenant.keys[key]; exists && oldTyp != "string" {
		tenant.DeleteKey(key)
	}
	tenant.keys[key] = "string"
	tenant.stringKeys[key] = value
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize
	tenant.mu.Unlock()

	conn.WriteString("OK")
}

// cmdDel 处理 DEL 命令
func (s *Server) cmdDel(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'DEL' command")
		return
	}

	deleted := 0
	for _, key := range args {
		if tenant.DeleteKey(key) {
			deleted++
		}
	}

	conn.WriteInt(deleted)
}

// cmdIncr 处理 INCR 命令
func (s *Server) cmdIncr(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'INCR' command")
		return
	}

	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	var val int64
	var exists bool
	if strVal, ok := tenant.stringKeys[key]; ok {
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

	// 检查内存
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, tenant.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.keys[key] = "string"
	tenant.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize

	conn.WriteInt(int(val))
}

// cmdIncrBy 处理 INCRBY 命令
func (s *Server) cmdIncrBy(conn redcon.Conn, tenant *TenantStore, args []string) {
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
	if strVal, ok := tenant.stringKeys[key]; ok {
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}

	val += incr
	newVal := strconv.FormatInt(val, 10)

	// 检查内存
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, tenant.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.keys[key] = "string"
	tenant.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize

	conn.WriteInt(int(val))
}

// cmdDecr 处理 DECR 命令
func (s *Server) cmdDecr(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'DECR' command")
		return
	}

	key := args[0]
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	var val int64
	var exists bool
	if strVal, ok := tenant.stringKeys[key]; ok {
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

	// 检查内存
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, tenant.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.keys[key] = "string"
	tenant.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize

	conn.WriteInt(int(val))
}

// cmdDecrBy 处理 DECRBY 命令
func (s *Server) cmdDecrBy(conn redcon.Conn, tenant *TenantStore, args []string) {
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
	if strVal, ok := tenant.stringKeys[key]; ok {
		val, err = strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError("ERR value is not an integer or out of range")
			return
		}
		exists = true
	}

	val -= decr
	newVal := strconv.FormatInt(val, 10)

	// 检查内存
	oldSize := int64(0)
	if exists {
		oldSize = tenant.EstimateMemory(key, tenant.stringKeys[key])
	}
	newSize := tenant.EstimateMemory(key, newVal)
	delta := newSize - oldSize

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.keys[key] = "string"
	tenant.stringKeys[key] = newVal
	if oldSize > 0 {
		tenant.usedBytes -= oldSize
	}
	tenant.usedBytes += newSize

	conn.WriteInt(int(val))
}

// cmdMGet 处理 MGET 命令
func (s *Server) cmdMGet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'MGET' command")
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	conn.WriteArray(len(args))
	for _, key := range args {
		// 检查是否过期
		if tenant.isKeyExpired(key) {
			conn.WriteNull()
			continue
		}
		if val, ok := tenant.stringKeys[key]; ok {
			conn.WriteBulkString(val)
		} else {
			conn.WriteNull()
		}
	}
}

// cmdMSet 处理 MSET 命令
func (s *Server) cmdMSet(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 || len(args)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'MSET' command")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	var totalDelta int64
	updates := make(map[string]string)

	for i := 0; i < len(args); i += 2 {
		key := args[i]
		value := args[i+1]

		oldSize := int64(0)
		if oldVal, exists := tenant.stringKeys[key]; exists {
			oldSize = tenant.EstimateMemory(key, oldVal)
		}
		newSize := tenant.EstimateMemory(key, value)
		totalDelta += newSize - oldSize

		updates[key] = value
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	// 应用更新
	for key, value := range updates {
		oldSize := int64(0)
		if oldVal, exists := tenant.stringKeys[key]; exists {
			oldSize = tenant.EstimateMemory(key, oldVal)
			tenant.usedBytes -= oldSize
		}
		if oldTyp, exists := tenant.keys[key]; exists && oldTyp != "string" {
			// 类型不同，需要先删除旧数据（这里简化处理）
			tenant.DeleteKey(key)
		}
		tenant.keys[key] = "string"
		tenant.stringKeys[key] = value
		tenant.usedBytes += tenant.EstimateMemory(key, value)
	}

	conn.WriteString("OK")
}
