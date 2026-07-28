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
	now := time.Now().UnixNano()
	for _, key := range args {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if _, ok := db.entries[key]; ok {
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
	if _, exists := db.entries[key]; !exists {
		conn.WriteInt(0)
		return
	}
	if seconds > 0 {
		db.setTTLUnsafe(key, time.Now().Add(time.Duration(seconds)*time.Second))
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
	e, exists := db.entries[key]
	if !exists {
		conn.WriteInt(-2)
		return
	}
	if e.expireAt == 0 {
		conn.WriteInt(-1)
		return
	}
	remaining := e.expireAt - time.Now().UnixNano()
	if remaining <= 0 {
		conn.WriteInt(-2)
		return
	}
	// 与 Redis 一致：毫秒剩余量四舍五入到秒。旧实现向下截断会把刚设置的
	// SETEX 50 报成 49；墙钟只有微秒精度时还会在 49/50 间抖动。
	conn.WriteInt(int((remaining/int64(time.Millisecond) + 500) / 1000))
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
	e, exists := db.entries[key]
	if !exists {
		conn.WriteInt(-2)
		return
	}
	if e.expireAt == 0 {
		conn.WriteInt(-1)
		return
	}
	remaining := e.expireAt - time.Now().UnixNano()
	if remaining <= 0 {
		conn.WriteInt(-2)
		return
	}
	conn.WriteInt(int(remaining / int64(time.Millisecond)))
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
	now := time.Now().UnixNano()
	for key := range db.entries {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if matchGlobPattern(pattern, key) {
			matches = append(matches, key)
		}
	}
	conn.WriteArray(len(matches))
	for _, key := range matches {
		conn.WriteBulkString(key)
	}
}

// defaultScanCount 是 SCAN 未指定 COUNT 时单次检查的 key 数量，与 Redis 默认值一致。
const defaultScanCount = 10

// scanOptions 是 SCAN 的可选参数。
type scanOptions struct {
	pattern  string
	count    int
	typeName string
}

// parseScanOptions 解析 SCAN 游标之后的 MATCH / COUNT / TYPE 参数。
func parseScanOptions(args []string) (scanOptions, string) {
	opts := scanOptions{pattern: "*", count: defaultScanCount}
	for i := 0; i < len(args); i++ {
		if i+1 >= len(args) {
			return opts, errMsgSyntax
		}
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			opts.pattern = args[i+1]
		case "COUNT":
			n, err := strconv.Atoi(args[i+1])
			if err != nil {
				return opts, errMsgNotInteger
			}
			if n < 1 {
				return opts, errMsgSyntax
			}
			opts.count = n
		case "TYPE":
			opts.typeName = strings.ToLower(args[i+1])
		default:
			return opts, errMsgSyntax
		}
		i++
	}
	return opts, ""
}

// cmdScan 处理 SCAN 命令。
//
// 游标是 db.order 的下标：每次调用只检查 COUNT 个 key 就返回，
// 由客户端带着新游标继续，避免一次性把整个 keyspace 塞进一个响应里。
// 与 Redis 一致，COUNT 约束的是「本次检查多少个 key」而非「返回多少个」，
// 因此返回的数组可能为空但游标非 0，客户端必须循环到游标为 0 才算结束。
func (s *Server) cmdScan(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SCAN' command")
		return
	}
	cursor, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil {
		conn.WriteError("ERR invalid cursor")
		return
	}
	opts, errMsg := parseScanOptions(args[1:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	total := len(db.order)
	pos := total
	// 游标越界（例如 keyspace 已缩小）时直接收尾，保证迭代一定能终止
	if cursor <= uint64(total) {
		pos = int(cursor)
	}

	now := time.Now().UnixNano()
	keys := make([]string, 0, opts.count)
	for examined := 0; pos < total && examined < opts.count; examined++ {
		key := db.order[pos]
		pos++
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if opts.typeName != "" && db.entries[key].typ != opts.typeName {
			continue
		}
		if !matchGlobPattern(opts.pattern, key) {
			continue
		}
		keys = append(keys, key)
	}

	next := uint64(pos)
	if pos >= total {
		next = 0
	}

	conn.WriteArray(2)
	conn.WriteBulkString(strconv.FormatUint(next, 10))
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
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteString("none")
		return
	}
	e, exists := db.entries[key]
	if !exists {
		conn.WriteString("none")
		return
	}
	conn.WriteString(e.typ)
}
