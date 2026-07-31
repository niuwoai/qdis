package redis

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// setOptions 是 SET 命令解析后的选项集合。
type setOptions struct {
	nx       bool
	xx       bool
	get      bool
	keepTTL  bool
	hasExp   bool
	expireAt time.Time
}

// parseSetOptions 解析 SET key value 之后的可选参数。
// 支持 Redis 6.0 的 EX/PX/EXAT/PXAT/KEEPTTL/NX/XX，以及 6.2 引入的 GET。
func parseSetOptions(cmdName string, args []string) (setOptions, string) {
	var opts setOptions

	for i := 0; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "NX":
			if opts.xx {
				return opts, errMsgSyntax
			}
			opts.nx = true

		case "XX":
			if opts.nx {
				return opts, errMsgSyntax
			}
			opts.xx = true

		case "GET":
			opts.get = true

		case "KEEPTTL":
			if opts.hasExp {
				return opts, errMsgSyntax
			}
			opts.keepTTL = true

		case "EX", "PX", "EXAT", "PXAT":
			unit := strings.ToUpper(args[i])
			if opts.hasExp || opts.keepTTL || i+1 >= len(args) {
				return opts, errMsgSyntax
			}
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil {
				return opts, errMsgNotInteger
			}
			// 相对过期时间必须为正；绝对时间戳允许指向过去（key 立即过期）
			if (unit == "EX" || unit == "PX") && n <= 0 {
				return opts, "ERR invalid expire time in '" + strings.ToLower(cmdName) + "' command"
			}
			switch unit {
			// time.Now 只在真的携带过期选项时才取：绝大多数 SET 不带，
			// 而这里位于每条 SET 的必经之路
			case "EX":
				opts.expireAt = time.Now().Add(time.Duration(n) * time.Second)
			case "PX":
				opts.expireAt = time.Now().Add(time.Duration(n) * time.Millisecond)
			case "EXAT":
				opts.expireAt = time.Unix(n, 0)
			case "PXAT":
				opts.expireAt = time.UnixMilli(n)
			}
			opts.hasExp = true
			i++

		default:
			return opts, errMsgSyntax
		}
	}
	return opts, ""
}

// cmdSet 处理 SET 命令（含 EX/PX/EXAT/PXAT/KEEPTTL/NX/XX/GET 选项）
func (s *Server) cmdSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("SET"))
		return
	}

	opts, errMsg := parseSetOptions("SET", args[2:])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	s.applySet(conn, tenant, db, args[0], args[1], opts)
}

// applySet 是 SET / SETNX / SETEX / PSETEX / GETSET 的共同写入路径。
func (s *Server) applySet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key, value string, opts setOptions) {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()

	// 先做惰性过期，否则 NX 会把「已过期但未回收」的 key 误判为仍然存在
	db.expireIfNeededUnsafe(key)

	oldEntry, exists := db.entries[key]
	oldType := typeNone
	storedKey := key
	if exists {
		oldType = oldEntry.valueType()
		// dispatch 的普通 SET 会借用 redcon 读缓冲作为查找 key。已有 key
		// 必须继续使用 map/order 中那份稳定字符串，尤其后面新增 TTL 时
		// ttlKeys 不能把短命的读缓冲引用存进去。
		pos := oldEntry.position()
		if pos >= 0 && pos < len(db.order) {
			storedKey = db.orderKeyUnsafe(pos)
		}
	}

	// GET 选项要求回写旧值，旧值非 string 时按 Redis 语义报 WRONGTYPE
	if opts.get && exists && oldType != TypeString {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	if (opts.nx && exists) || (opts.xx && !exists) {
		if opts.get {
			s.writeOldString(conn, db, key, exists && oldType == TypeString)
			return
		}
		conn.WriteNull()
		return
	}

	oldSize := db.estimateKeyMemoryUnsafe(key)
	newSize := tenant.EstimateMemory(key, value)
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	if !exists {
		// 新 key 会同时进入 entries 与迭代顺序表，必须在真正入表前取得
		// 独立 backing。放到配额检查之后，拒绝的写入不为 key 白白分配。
		storedKey = strings.Clone(key)
	}

	oldValue, hadOldValue := "", false
	if opts.get && exists {
		oldValue, hadOldValue = db.stringVal(key)
	}

	// KEEPTTL 需要在删除旧 key 之前把过期时间取出来
	var keptTTL time.Time
	var hasKeptTTL bool
	if opts.keepTTL && exists && oldEntry.hasTTL() {
		keptTTL, hasKeptTTL = time.Unix(0, db.ttlKeys[key]), true
	}

	db.setStringEntryUnsafe(storedKey, value)

	switch {
	case opts.hasExp:
		db.setTTLUnsafe(storedKey, opts.expireAt)
	case hasKeptTTL:
		db.setTTLUnsafe(storedKey, keptTTL)
	}

	if opts.get {
		if hadOldValue {
			conn.WriteBulkString(oldValue)
		} else {
			conn.WriteNull()
		}
		return
	}
	conn.WriteString("OK")
}

// writeOldString 在 NX/XX 未满足且带 GET 选项时回写旧值。调用方必须已持有写锁。
func (s *Server) writeOldString(conn redcon.Conn, db *RedisDB, key string, isString bool) {
	if !isString {
		conn.WriteNull()
		return
	}
	if val, ok := db.stringVal(key); ok {
		conn.WriteBulkString(val)
		return
	}
	conn.WriteNull()
}

// cmdSetNX 处理 SETNX 命令：仅当 key 不存在时写入，返回 1/0
func (s *Server) cmdSetNX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("SETNX"))
		return
	}

	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()

	key, value := args[0], args[1]
	db.expireIfNeededUnsafe(key)
	if _, exists := db.entries[key]; exists {
		conn.WriteInt(0)
		return
	}

	newSize := tenant.EstimateMemory(key, value)
	if !tenant.hasRoomUnsafe(newSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	db.setStringEntryUnsafe(key, value)
	conn.WriteInt(1)
}

// cmdSetEX 处理 SETEX / PSETEX 命令
func (s *Server) cmdSetEX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, unit time.Duration, cmdName string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs(cmdName))
		return
	}

	n, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	if n <= 0 {
		conn.WriteError("ERR invalid expire time in '" + strings.ToLower(cmdName) + "' command")
		return
	}

	opts := setOptions{hasExp: true, expireAt: time.Now().Add(time.Duration(n) * unit)}
	s.applySet(conn, tenant, db, args[0], args[2], opts)
}

// cmdGetSet 处理 GETSET 命令：返回旧值并写入新值，同时清除 TTL
func (s *Server) cmdGetSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("GETSET"))
		return
	}
	s.applySet(conn, tenant, db, args[0], args[1], setOptions{get: true})
}

// cmdGet 处理 GET 命令
func (s *Server) cmdGet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("GET"))
		return
	}

	key := args[0]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 过期判定只需读锁：实际回收交给写命令的惰性过期与后台回收器，
	// 读命令不再为此抢独占锁
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteNull()
		return
	}

	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	// 零拷贝：redcon 的 WriteBulk 会同步把字节拷进连接的写缓冲，
	// 不会留住这个切片，因此可以直接把底层数组交出去
	val, ok := db.stringBytes(key)
	if !ok {
		conn.WriteNull()
		return
	}
	conn.WriteBulk(val)
}

// cmdDel 处理 DEL 命令
func (s *Server) cmdDel(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("DEL"))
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

// incrBy 是 INCR/INCRBY/DECR/DECRBY 的共同实现。
// 四个命令唯一的差别只有步长，合并后类型校验与内存计量只需维护一份。
func (s *Server) incrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key string, delta int64) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(key)

	// 对 list/hash/set 等非 string 类型执行 INCR 必须报错，
	// 否则会把原值静默覆盖成计数器，造成数据丢失
	if db.wrongTypeUnsafe(key, TypeString) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	var val int64
	oldSize := int64(0)
	if strVal, ok := db.stringVal(key); ok {
		parsed, err := strconv.ParseInt(strVal, 10, 64)
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		val = parsed
		if tenant.StorageMode() == StorageModeMemory {
			oldSize = stringValueSize(strVal)
		}
	}

	// 溢出检测：Redis 对越界递增返回错误而不是回绕
	if (delta > 0 && val > (1<<63-1)-delta) || (delta < 0 && val < -(1<<63)-delta) {
		conn.WriteError("ERR increment or decrement would overflow")
		return
	}
	val += delta

	newVal := strconv.FormatInt(val, 10)
	newSize := int64(0)
	if tenant.StorageMode() == StorageModeMemory {
		newSize = stringValueSize(newVal)
	}
	if !tenant.hasRoomUnsafe(db.newKeyBaseCharge(key) + newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	db.updateStringEntryUnsafe(key, newVal)
	conn.WriteInt64(val)
}

// cmdIncr 处理 INCR 命令
func (s *Server) cmdIncr(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("INCR"))
		return
	}
	s.incrBy(conn, tenant, db, args[0], 1)
}

// cmdDecr 处理 DECR 命令
func (s *Server) cmdDecr(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("DECR"))
		return
	}
	s.incrBy(conn, tenant, db, args[0], -1)
}

// cmdIncrBy 处理 INCRBY 命令
func (s *Server) cmdIncrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("INCRBY"))
		return
	}
	incr, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	s.incrBy(conn, tenant, db, args[0], incr)
}

// cmdDecrBy 处理 DECRBY 命令
func (s *Server) cmdDecrBy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("DECRBY"))
		return
	}
	decr, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	// -(-9223372036854775808) 会溢出，直接交给 incrBy 的溢出检测拦截
	if decr == -(1 << 63) {
		conn.WriteError("ERR increment or decrement would overflow")
		return
	}
	s.incrBy(conn, tenant, db, args[0], -decr)
}

// cmdMGet 处理 MGET 命令
func (s *Server) cmdMGet(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("MGET"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	now := time.Now().UnixNano()
	conn.WriteArray(len(args))
	for _, key := range args {
		// MGET 对类型不符的 key 返回 nil 而非报错，与 Redis 一致
		if db.isKeyExpiredUnsafe(key, now) || db.wrongTypeUnsafe(key, TypeString) {
			conn.WriteNull()
			continue
		}
		if val, ok := db.stringVal(key); ok {
			conn.WriteBulkString(val)
		} else {
			conn.WriteNull()
		}
	}
}

// cmdMSet 处理 MSET 命令
func (s *Server) cmdMSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 || len(args)%2 != 0 {
		conn.WriteError(errWrongArgs("MSET"))
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	updates := make(map[string]string, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		updates[args[i]] = args[i+1]
	}

	var totalDelta int64
	for key, value := range updates {
		totalDelta += tenant.EstimateMemory(key, value) - db.estimateKeyMemoryUnsafe(key)
	}
	if !tenant.hasRoomUnsafe(totalDelta) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	for key, value := range updates {
		db.setStringEntryUnsafe(key, value)
	}
	conn.WriteString("OK")
}
