package redis

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// cmdExists 处理 EXISTS 命令
func (s *Server) cmdExists(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'EXISTS' command")
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	count := 0
	for _, key := range args {
		// 过期键不计入存在（不在此处删除，避免锁重入）
		if tenant.isKeyExpired(key) {
			continue
		}
		if _, ok := tenant.keys[key]; ok {
			count++
		}
	}

	conn.WriteInt(count)
}

// cmdExpire 处理 EXPIRE 命令
func (s *Server) cmdExpire(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'EXPIRE' command")
		return
	}

	key := args[0]
	seconds, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	if _, exists := tenant.keys[key]; !exists {
		conn.WriteInt(0)
		return
	}

	if seconds > 0 {
		tenant.ttl[key] = time.Now().Add(time.Duration(seconds) * time.Second)
		conn.WriteInt(1)
	} else {
		delete(tenant.ttl, key)
		conn.WriteInt(0)
	}
}

// cmdTTL 处理 TTL 命令
func (s *Server) cmdTTL(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'TTL' command")
		return
	}

	key := args[0]
	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	if _, exists := tenant.keys[key]; !exists {
		conn.WriteInt(-2)
		return
	}

	if expireTime, ok := tenant.ttl[key]; ok {
		remaining := expireTime.Sub(time.Now())
		if remaining <= 0 {
			// 已过期，删除键
			tenant.DeleteKey(key)
			conn.WriteInt(-2)
			return
		}
		seconds := int64(remaining.Seconds())
		if seconds < 0 {
			seconds = -1
		}
		conn.WriteInt(int(seconds))
	} else {
		conn.WriteInt(-1)
	}
}

// cmdPTTL 处理 PTTL 命令
func (s *Server) cmdPTTL(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'PTTL' command")
		return
	}

	key := args[0]
	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	if _, exists := tenant.keys[key]; !exists {
		conn.WriteInt(-2)
		return
	}

	if expireTime, ok := tenant.ttl[key]; ok {
		remaining := expireTime.Sub(time.Now())
		if remaining <= 0 {
			// 已过期，删除键
			tenant.DeleteKey(key)
			conn.WriteInt(-2)
			return
		}
		millis := int64(remaining.Milliseconds())
		if millis < 0 {
			millis = -1
		}
		conn.WriteInt(int(millis))
	} else {
		conn.WriteInt(-1)
	}
}

// cmdKeys 处理 KEYS 命令
func (s *Server) cmdKeys(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'KEYS' command")
		return
	}

	pattern := args[0]
	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	var matches []string
	for key := range tenant.keys {
		if matchPattern(pattern, key) {
			matches = append(matches, key)
		}
	}

	conn.WriteArray(len(matches))
	for _, key := range matches {
		conn.WriteBulkString(key)
	}
}

// matchPattern 简单的模式匹配（支持 * 和 ?）
func matchPattern(pattern, key string) bool {
	if pattern == "*" {
		return true
	}

	// 简单的通配符匹配
	if strings.Contains(pattern, "*") || strings.Contains(pattern, "?") {
		// 简化实现：只支持 * 在末尾
		if strings.HasSuffix(pattern, "*") {
			prefix := strings.TrimSuffix(pattern, "*")
			return strings.HasPrefix(key, prefix)
		}
		return pattern == key
	}

	return pattern == key
}

// cmdScan 处理 SCAN 命令（简化实现）
func (s *Server) cmdScan(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SCAN' command")
		return
	}

	_, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		conn.WriteError("ERR invalid cursor")
		return
	}

	pattern := "*"
	if len(args) >= 3 && strings.ToUpper(args[1]) == "MATCH" {
		pattern = args[2]
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	var keys []string
	for key := range tenant.keys {
		if matchPattern(pattern, key) {
			keys = append(keys, key)
		}
	}

	// 简化实现：返回所有匹配的 key
	conn.WriteArray(2)
	conn.WriteBulkString("0") // 游标为 0 表示完成
	conn.WriteArray(len(keys))
	for _, key := range keys {
		conn.WriteBulkString(key)
	}
}

// cmdType 处理 TYPE 命令
func (s *Server) cmdType(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'TYPE' command")
		return
	}

	key := args[0]
	
	// 检查是否过期
	if tenant.checkAndDeleteExpired(key) {
		conn.WriteString("none")
		return
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	typ, exists := tenant.keys[key]
	if !exists {
		conn.WriteString("none")
		return
	}

	conn.WriteString(typ)
}
