package redis

import (
	"time"

	"github.com/tidwall/redcon"
)

// cmdExists 处理 EXISTS 命令
func (s *Server) cmdExists(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("EXISTS"))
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
	s.applyExpire(conn, db, "EXPIRE", args)
}

// 四种 TTL 查询共用毫秒时钟。先把两个时刻分别换算成毫秒再求差，
// 避免当前时间的微秒尾数让 PTTL 少报 1，或让 TTL 在半秒边界向下取整。
func ttlReply(conn redcon.Conn, db *RedisDB, cmd string, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs(cmd))
		return
	}
	key := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	e := db.entries[key]
	if e == nil {
		conn.WriteInt(-2)
		return
	}
	if !e.hasTTL() {
		conn.WriteInt(-1)
		return
	}
	now := db.tenant.commandTime()
	at := db.ttlKeys[key]
	if at <= now.UnixNano() {
		conn.WriteInt(-2)
		return
	}
	ms := at / int64(time.Millisecond)
	if cmd == "TTL" || cmd == "PTTL" {
		ms -= now.UnixMilli()
	}
	if cmd == "TTL" || cmd == "EXPIRETIME" {
		const millisPerSecond = int64(time.Second / time.Millisecond)
		ms = (ms + millisPerSecond/2) / millisPerSecond
	}
	conn.WriteInt64(ms)
}

func (s *Server) cmdTTL(conn redcon.Conn, db *RedisDB, args []string) {
	ttlReply(conn, db, "TTL", args)
}

func (s *Server) cmdPTTL(conn redcon.Conn, db *RedisDB, args []string) {
	ttlReply(conn, db, "PTTL", args)
}

// cmdKeys 处理 KEYS 命令
func (s *Server) cmdKeys(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("KEYS"))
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

func (s *Server) cmdScan(conn redcon.Conn, db *RedisDB, args []string) {
	opts, ok := parseScan(conn, "SCAN", args, true)
	if !ok {
		return
	}
	db.tenant.mu.RLock()
	now := db.tenant.commandTime().UnixNano()
	start, end := opts.window(len(db.order))
	keys := make([]string, 0, end-start)
	for pos := end - 1; pos >= start; pos-- {
		key := db.orderKeyUnsafe(pos)
		if db.isKeyExpiredUnsafe(key, now) || (opts.filterType && db.entries[key].valueType() != opts.typ) {
			continue
		}
		if matchGlobPattern(opts.pattern, key) {
			keys = append(keys, key)
		}
	}
	db.tenant.mu.RUnlock()
	scanReply(conn, start, keys)
}

// cmdType 处理 TYPE 命令
func (s *Server) cmdType(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("TYPE"))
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
	conn.WriteString(e.valueType().String())
}
