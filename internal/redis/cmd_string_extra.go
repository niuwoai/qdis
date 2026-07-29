package redis

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// 字符串命令补齐批：APPEND/STRLEN/GETRANGE/SETRANGE/GETDEL/GETEX/
// INCRBYFLOAT/MSETNX。写命令的计费一律走「旧值全额退、新值全额收」
// 的差额口径，与 applySet 相同。

// mutateString 是「读旧串 → 变换 → 写回」类命令的公共骨架。
// transform 返回新值；错误信息非空时原样回给客户端且不写入。
func (s *Server) mutateString(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string,
	transform func(old string, existed bool) (string, string), reply func(newVal string)) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	old, existed := db.stringVal(key)
	newVal, errMsg := transform(old, existed)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	oldSize := db.estimateKeyMemoryUnsafe(key)
	newSize := tenant.EstimateMemory(key, newVal)
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	// APPEND/SETRANGE/INCRBYFLOAT 都是原地改值，Redis 保留 TTL
	db.updateStringEntryUnsafe(key, newVal)
	reply(newVal)
}

// cmdAppend 处理 APPEND：追加并返回新长度。
//
// 不走 mutateString：那条通路会「读出旧串 → 拼出新串 → 整体写回」，每次都复制
// 整个值，反复追加同一个 key 就是 O(n²)——实测追加出一个 1.6MB 的串要 7.9 秒。
// 这里直接在原 buffer 上 append，靠 Go 的容量倍增拿到摊还 O(1)。
func (s *Server) cmdAppend(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'APPEND' command")
		return
	}
	key, suffix := args[0], args[1]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	// 配额按「新增的字节数」预估。append 的容量倍增可能多占一些，
	// 实际增量由 appendStringEntryUnsafe 按 cap 差如实记账。
	charge := int64(len(suffix))
	if _, exists := db.entries[key]; !exists {
		charge += db.newKeyBaseCharge(key)
	}
	if !tenant.hasRoomUnsafe(charge) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	conn.WriteInt(db.appendStringEntryUnsafe(key, suffix))
}

// cmdStrLen 处理 STRLEN
func (s *Server) cmdStrLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'STRLEN' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteInt(0)
		return
	}
	val, _ := db.stringVal(args[0])
	conn.WriteInt(len(val))
}

// rangeIndexes 把可为负的 [start, end] 归一化为切片下标 [from, to)
func rangeIndexes(length, start, end int) (int, int) {
	if start < 0 {
		start += length
	}
	if end < 0 {
		end += length
	}
	if start < 0 {
		start = 0
	}
	if end >= length {
		end = length - 1
	}
	if length == 0 || start > end {
		return 0, 0
	}
	return start, end + 1
}

// cmdGetRange 处理 GETRANGE（闭区间，支持负下标）
func (s *Server) cmdGetRange(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'GETRANGE' command")
		return
	}
	start, err1 := strconv.Atoi(args[1])
	end, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteBulkString("")
		return
	}
	val, _ := db.stringVal(args[0])
	from, to := rangeIndexes(len(val), start, end)
	conn.WriteBulkString(val[from:to])
}

// cmdSetRange 处理 SETRANGE：偏移写入，不足处补零字节
func (s *Server) cmdSetRange(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'SETRANGE' command")
		return
	}
	offset, err := strconv.Atoi(args[1])
	if err != nil || offset < 0 {
		conn.WriteError("ERR offset is out of range")
		return
	}
	patch := args[2]
	s.mutateString(conn, tenant, db, args[0],
		func(old string, _ bool) (string, string) {
			if len(patch) == 0 {
				return old, ""
			}
			need := offset + len(patch)
			b := make([]byte, max(need, len(old)))
			copy(b, old)
			copy(b[offset:], patch)
			return string(b), ""
		},
		func(newVal string) { conn.WriteInt(len(newVal)) })
}

// cmdGetDel 处理 GETDEL：读出并删除
func (s *Server) cmdGetDel(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'GETDEL' command")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	val, ok := db.stringVal(args[0])
	if !ok {
		conn.WriteNull()
		return
	}
	db.deleteKeyUnsafe(args[0])
	conn.WriteBulkString(val)
}

// cmdGetEx 处理 GETEX key [EX s|PX ms|EXAT ts|PXAT ms|PERSIST]
func (s *Server) cmdGetEx(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'GETEX' command")
		return
	}
	var expireAt time.Time
	hasExp, persist := false, false
	rest := args[1:]
	for i := 0; i < len(rest); i++ {
		switch strings.ToUpper(rest[i]) {
		case "PERSIST":
			if hasExp {
				conn.WriteError(errMsgSyntax)
				return
			}
			persist = true
		case "EX", "PX", "EXAT", "PXAT":
			if hasExp || persist || i+1 >= len(rest) {
				conn.WriteError(errMsgSyntax)
				return
			}
			n, err := strconv.ParseInt(rest[i+1], 10, 64)
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			switch strings.ToUpper(rest[i]) {
			case "EX":
				expireAt = time.Now().Add(time.Duration(n) * time.Second)
			case "PX":
				expireAt = time.Now().Add(time.Duration(n) * time.Millisecond)
			case "EXAT":
				expireAt = time.Unix(n, 0)
			case "PXAT":
				expireAt = time.UnixMilli(n)
			}
			hasExp = true
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if db.wrongTypeUnsafe(args[0], TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	val, ok := db.stringVal(args[0])
	if !ok {
		conn.WriteNull()
		return
	}
	switch {
	case hasExp:
		db.setTTLUnsafe(args[0], expireAt)
	case persist:
		db.clearTTLUnsafe(args[0])
	}
	conn.WriteBulkString(val)
}

// cmdIncrByFloat 处理 INCRBYFLOAT
func (s *Server) cmdIncrByFloat(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'INCRBYFLOAT' command")
		return
	}
	delta, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		conn.WriteError("ERR value is not a valid float")
		return
	}
	s.mutateString(conn, tenant, db, args[0],
		func(old string, existed bool) (string, string) {
			cur := 0.0
			if existed {
				cur, err = strconv.ParseFloat(old, 64)
				if err != nil {
					return "", "ERR value is not a valid float"
				}
			}
			// 与 Redis 一致：结果去掉多余的尾零
			return strconv.FormatFloat(cur+delta, 'f', -1, 64), ""
		},
		func(newVal string) { conn.WriteBulkString(newVal) })
}

// cmdMSetNX 处理 MSETNX：任一 key 已存在则整体不写
func (s *Server) cmdMSetNX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 || len(args)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'MSETNX' command")
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	var delta int64
	for i := 0; i < len(args); i += 2 {
		db.expireIfNeededUnsafe(args[i])
		if _, exists := db.entries[args[i]]; exists {
			conn.WriteInt(0)
			return
		}
		delta += tenant.EstimateMemory(args[i], args[i+1])
	}
	if !tenant.hasRoomUnsafe(delta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	for i := 0; i < len(args); i += 2 {
		db.setStringEntryUnsafe(args[i], args[i+1])
	}
	conn.WriteInt(1)
}
