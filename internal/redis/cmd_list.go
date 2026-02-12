package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// cmdLPush 处理 LPUSH 命令
func (s *Server) cmdLPush(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'LPUSH' command")
		return
	}

	key := args[0]
	values := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	// 检查 key 类型
	if typ, exists := tenant.keys[key]; exists && typ != "list" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 初始化 list
	if _, ok := tenant.listKeys[key]; !ok {
		tenant.listKeys[key] = make([]string, 0)
		tenant.keys[key] = "list"
	}

	list := tenant.listKeys[key]

	// 计算内存变化
	var totalDelta int64
	for _, val := range values {
		totalDelta += int64(len(val))
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	// 从头部插入
	for _, val := range values {
		list = append([]string{val}, list...)
	}
	tenant.listKeys[key] = list
	tenant.usedBytes += totalDelta

	conn.WriteInt(len(list))
}

// cmdRPush 处理 RPUSH 命令
func (s *Server) cmdRPush(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'RPUSH' command")
		return
	}

	key := args[0]
	values := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	// 检查 key 类型
	if typ, exists := tenant.keys[key]; exists && typ != "list" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 初始化 list
	if _, ok := tenant.listKeys[key]; !ok {
		tenant.listKeys[key] = make([]string, 0)
		tenant.keys[key] = "list"
	}

	list := tenant.listKeys[key]

	// 计算内存变化
	var totalDelta int64
	for _, val := range values {
		totalDelta += int64(len(val))
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	// 从尾部插入
	list = append(list, values...)
	tenant.listKeys[key] = list
	tenant.usedBytes += totalDelta

	conn.WriteInt(len(list))
}

// cmdLPop 处理 LPOP 命令
func (s *Server) cmdLPop(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'LPOP' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteNull()
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list, ok := tenant.listKeys[key]
	if !ok || len(list) == 0 {
		conn.WriteNull()
		return
	}

	val := list[0]
	list = list[1:]
	tenant.listKeys[key] = list

	if len(list) == 0 {
		delete(tenant.listKeys, key)
		delete(tenant.keys, key)
	}

	tenant.usedBytes -= int64(len(val))
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteBulkString(val)
}

// cmdRPop 处理 RPOP 命令
func (s *Server) cmdRPop(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'RPOP' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteNull()
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list, ok := tenant.listKeys[key]
	if !ok || len(list) == 0 {
		conn.WriteNull()
		return
	}

	val := list[len(list)-1]
	list = list[:len(list)-1]
	tenant.listKeys[key] = list

	if len(list) == 0 {
		delete(tenant.listKeys, key)
		delete(tenant.keys, key)
	}

	tenant.usedBytes -= int64(len(val))
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteBulkString(val)
}

// cmdLRange 处理 LRANGE 命令
func (s *Server) cmdLRange(conn redcon.Conn, tenant *TenantStore, args []string) {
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

	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteArray(0)
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	list, ok := tenant.listKeys[key]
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
func (s *Server) cmdLLen(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'LLEN' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteInt(0)
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	list, ok := tenant.listKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(list))
}
