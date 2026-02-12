package redis

import (
	"github.com/tidwall/redcon"
)

// cmdSAdd 处理 SADD 命令
func (s *Server) cmdSAdd(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SADD' command")
		return
	}

	key := args[0]
	members := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	// 检查 key 类型
	if typ, exists := tenant.keys[key]; exists && typ != "set" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 初始化 set
	if _, ok := tenant.setKeys[key]; !ok {
		tenant.setKeys[key] = make(map[string]struct{})
		tenant.keys[key] = "set"
	}

	set := tenant.setKeys[key]
	added := 0

	// 计算内存变化
	var totalDelta int64
	for _, member := range members {
		if _, exists := set[member]; !exists {
			totalDelta += int64(len(member))
			added++
		}
		set[member] = struct{}{}
	}

	if tenant.usedBytes+totalDelta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	tenant.usedBytes += totalDelta
	conn.WriteInt(added)
}

// cmdSRem 处理 SREM 命令
func (s *Server) cmdSRem(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'SREM' command")
		return
	}

	key := args[0]
	members := args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	set, ok := tenant.setKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	removed := 0
	var freedBytes int64
	for _, member := range members {
		if _, exists := set[member]; exists {
			freedBytes += int64(len(member))
			delete(set, member)
			removed++
		}
	}

	if len(set) == 0 {
		delete(tenant.setKeys, key)
		delete(tenant.keys, key)
	}

	tenant.usedBytes -= freedBytes
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}

	conn.WriteInt(removed)
}

// cmdSMembers 处理 SMEMBERS 命令
func (s *Server) cmdSMembers(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'SMEMBERS' command")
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

	set, ok := tenant.setKeys[key]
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
func (s *Server) cmdSIsMember(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'SISMEMBER' command")
		return
	}

	key := args[0]
	member := args[1]

	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteInt(0)
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	set, ok := tenant.setKeys[key]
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
func (s *Server) cmdSCard(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'SCARD' command")
		return
	}

	key := args[0]

	if tenant.checkAndDeleteExpired(key) {
		conn.WriteInt(0)
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	set, ok := tenant.setKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt(len(set))
}
