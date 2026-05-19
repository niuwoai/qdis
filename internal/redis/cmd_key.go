package redis

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// cmdExists 处理 EXISTS 命令
func (s *Server) cmdExists(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'EXISTS' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	count := 0
	now := time.Now()
	for _, key := range args {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if _, ok := db.keys[key]; ok {
			count++
		}
	}
	conn.WriteInt(count)
}

// cmdExpire 处理 EXPIRE 命令
func (s *Server) cmdExpire(conn redcon.Conn, db *RedisDB, args []string) {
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
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	if _, exists := db.keys[key]; !exists {
		conn.WriteInt(0)
		return
	}
	if seconds > 0 {
		db.ttl[key] = time.Now().Add(time.Duration(seconds) * time.Second)
		conn.WriteInt(1)
	} else {
		db.deleteKeyUnsafe(key)
		conn.WriteInt(1)
	}
}

// cmdTTL 处理 TTL 命令
func (s *Server) cmdTTL(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'TTL' command")
		return
	}
	key := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if _, exists := db.keys[key]; !exists {
		conn.WriteInt(-2)
		return
	}
	if expireTime, ok := db.ttl[key]; ok {
		remaining := expireTime.Sub(time.Now())
		if remaining <= 0 {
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
func (s *Server) cmdPTTL(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'PTTL' command")
		return
	}
	key := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if _, exists := db.keys[key]; !exists {
		conn.WriteInt(-2)
		return
	}
	if expireTime, ok := db.ttl[key]; ok {
		remaining := expireTime.Sub(time.Now())
		if remaining <= 0 {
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
func (s *Server) cmdKeys(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'KEYS' command")
		return
	}
	pattern := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	var matches []string
	now := time.Now()
	for key := range db.keys {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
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
	if strings.Contains(pattern, "*") || strings.Contains(pattern, "?") {
		if strings.HasSuffix(pattern, "*") {
			prefix := strings.TrimSuffix(pattern, "*")
			return strings.HasPrefix(key, prefix)
		}
		return pattern == key
	}
	return pattern == key
}

// cmdScan 处理 SCAN 命令（简化实现）
func (s *Server) cmdScan(conn redcon.Conn, db *RedisDB, args []string) {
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
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	var keys []string
	now := time.Now()
	for key := range db.keys {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if matchPattern(pattern, key) {
			keys = append(keys, key)
		}
	}
	conn.WriteArray(2)
	conn.WriteBulkString("0")
	conn.WriteArray(len(keys))
	for _, key := range keys {
		conn.WriteBulkString(key)
	}
}

// cmdType 处理 TYPE 命令
func (s *Server) cmdType(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'TYPE' command")
		return
	}
	key := args[0]
	if db.CheckAndDeleteExpired(key) {
		conn.WriteString("none")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	typ, exists := db.keys[key]
	if !exists {
		conn.WriteString("none")
		return
	}
	conn.WriteString(typ)
}
