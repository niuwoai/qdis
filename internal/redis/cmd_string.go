package redis

import (
	"math"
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
func parseSetOptions(cmdName string, args []string, now func() time.Time) (setOptions, string) {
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
				opts.expireAt = now().Add(time.Duration(n) * time.Second)
			case "PX":
				opts.expireAt = now().Add(time.Duration(n) * time.Millisecond)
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

	opts, errMsg := parseSetOptions("SET", args[2:], tenant.commandTime)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	s.applySet(conn, tenant, db, args[0], args[1], opts)
}

// checkWriteRoomUnsafe 在淘汰前后检查磁盘错误。调用方已持有租户写锁。
func (db *RedisDB) checkWriteRoomUnsafe(conn redcon.Conn, delta int64, protected ...string) bool {
	return db.checkRoomWithSourceUnsafe(conn, delta, nil, protected...)
}

func (db *RedisDB) checkRoomWithSourceUnsafe(conn redcon.Conn, delta int64, source *entry, protected ...string) bool {
	t := db.tenant
	if t.writeStorageError(conn) {
		return false
	}
	if !t.hasRoomWithSourceUnsafe(delta, source, db, protected...) {
		if !t.writeStorageError(conn) {
			conn.WriteError(errMsgMemoryLimit)
		}
		return false
	}
	return !t.writeStorageError(conn)
}

// applySet 是 SET / SETEX / PSETEX / GETSET 的共同写入路径。
func (s *Server) applySet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key, value string, opts setOptions) {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()

	// 先做惰性过期，否则 NX 会把「已过期但未回收」的 key 误判为仍然存在
	db.expireIfNeededUnsafe(key)
	if tenant.writeStorageError(conn) {
		return
	}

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
		suppressEffect(conn)
		if opts.get {
			s.writeOldString(conn, db, key, exists && oldType == TypeString)
			return
		}
		conn.WriteNull()
		return
	}

	oldValue, hadOldValue := "", false
	if opts.get && exists {
		oldValue, hadOldValue = db.stringVal(key)
		if tenant.writeStorageError(conn) {
			return
		}
	}
	oldSize := db.estimateKeyMemoryUnsafe(key)
	newSize := tenant.EstimateMemory(key, value)
	if opts.hasExp || (opts.keepTTL && exists && oldEntry.hasTTL()) {
		newSize += ttlOverheadBytes
	}
	if !db.checkWriteRoomUnsafe(conn, newSize-oldSize, key) {
		return
	}

	if !exists {
		// 新 key 会同时进入 entries 与迭代顺序表，必须在真正入表前取得
		// 独立 backing。放到配额检查之后，拒绝的写入不为 key 白白分配。
		storedKey = strings.Clone(key)
	}

	// KEEPTTL 需要在删除旧 key 之前把过期时间取出来
	var keptTTL time.Time
	var hasKeptTTL bool
	if opts.keepTTL && exists && oldEntry.hasTTL() {
		keptTTL, hasKeptTTL = time.Unix(0, db.ttlKeys[key]), true
	}

	if err := db.setStringEntryUnsafe(storedKey, value); err != nil {
		conn.WriteError(errMsgDiskKV)
		return
	}

	switch {
	case opts.hasExp:
		db.setTTLUnsafe(storedKey, opts.expireAt.Truncate(time.Millisecond))
	case hasKeptTTL:
		db.setTTLUnsafe(storedKey, keptTTL)
	}
	if tenant.collectEvictions && (opts.hasExp || opts.keepTTL || opts.nx || opts.xx || opts.get) {
		db.recordStringEffect(conn, storedKey, value)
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
	if !db.tenant.writeStorageError(conn) {
		conn.WriteNull()
	}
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
	if tenant.writeStorageError(conn) {
		return
	}
	if _, exists := db.entries[key]; exists {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}

	newSize := tenant.EstimateMemory(key, value)
	if !db.checkWriteRoomUnsafe(conn, newSize, key) {
		return
	}
	if err := db.setStringEntryUnsafe(key, value); err != nil {
		conn.WriteError(errMsgDiskKV)
		return
	}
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

	opts := setOptions{hasExp: true, expireAt: tenant.commandTime().Add(time.Duration(n) * unit)}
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

	if tenant.writeStorageError(conn) {
		return
	}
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
		if tenant.writeStorageError(conn) {
			return
		}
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
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	if db.tenant.writeStorageError(conn) {
		return
	}
	if db.tenant.storageMode == StorageModeDiskKV {
		var diskKeys []string
		for _, key := range args {
			if e := db.entries[key]; e != nil && e.valueType() == TypeString {
				diskKeys = append(diskKeys, key)
			}
		}
		if len(diskKeys) != 0 {
			if err := db.tenant.diskKV.deleteMany(db.index, diskKeys); err != nil {
				conn.WriteError(errMsgDiskKV)
				return
			}
		}
	}
	deleted := 0
	var removed []string
	if len(args) > 1 && (db.tenant.collectEvictions || db.tenant.watch.active.Load() != 0) {
		removed = make([]string, 0, len(args))
	}
	now := db.tenant.commandTime().UnixNano()
	for _, key := range args {
		if e := db.entries[key]; e != nil {
			if db.isKeyExpiredUnsafe(key, now) {
				db.tenant.expiredKeys.Add(1)
				db.tenant.watch.touch(db.index, []string{key})
			} else {
				deleted++
				if removed != nil {
					removed = append(removed, key)
				}
			}
			db.removeEntryUnsafe(key, e)
		}
	}
	if deleted == 0 {
		suppressEffect(conn)
	} else if removed != nil && deleted != len(args) {
		recordEffect(conn, "DEL", removed)
	}
	conn.WriteInt(deleted)
}

// 旧 AOF 记录的是当时已成功执行的原始命令，可能包含 +1、001 或 -0。
// 只为内部回放保留原解析规则，客户端、事务及脚本均使用严格格式。
func parseCommandInt64(conn redcon.Conn, raw string) (int64, bool) {
	if _, replay := conn.(*replayWriter); replay {
		n, err := strconv.ParseInt(raw, 10, 64)
		return n, err == nil
	}
	return parseRedisInt64(raw)
}

// parseRedisInt64 只接受 0 或首位非零的十进制数，可带负号。先限制长度，
// 避免 ParseInt 在错误路径上复制整个超长值。
func parseRedisInt64(raw string) (int64, bool) {
	if raw == "0" {
		return 0, true
	}
	digits := strings.TrimPrefix(raw, "-")
	if len(digits) == 0 || len(digits) > len("9223372036854775807") || digits[0] < '1' || digits[0] > '9' {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	return n, err == nil
}

const errMsgCounterOverflow = "ERR increment or decrement would overflow"

func checkedAddInt64(value, delta int64) (int64, bool) {
	if (delta > 0 && value > math.MaxInt64-delta) || (delta < 0 && value < math.MinInt64-delta) {
		return 0, false
	}
	return value + delta, true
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
		parsed, valid := parseCommandInt64(conn, strVal)
		if !valid {
			conn.WriteError(errMsgNotInteger)
			return
		}
		val = parsed
		if tenant.StorageMode() == StorageModeMemory {
			oldSize = stringBufSize(db.entries[key].buf)
		}
	}
	if tenant.writeStorageError(conn) {
		return
	}

	val, ok := checkedAddInt64(val, delta)
	if !ok {
		conn.WriteError(errMsgCounterOverflow)
		return
	}

	newVal := strconv.FormatInt(val, 10)
	newSize := int64(0)
	if tenant.StorageMode() == StorageModeMemory {
		newSize = stringValueSize(newVal)
	}
	if !db.checkWriteRoomUnsafe(conn, db.newKeyBaseCharge(key)+newSize-oldSize, key) {
		return
	}
	if err := db.updateStringEntryUnsafe(key, newVal); err != nil {
		conn.WriteError(errMsgDiskKV)
		return
	}
	if tenant.collectEvictions {
		db.recordStringEffect(conn, key, newVal)
	}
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
	incr, ok := parseCommandInt64(conn, args[1])
	if !ok {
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
	decr, ok := parseCommandInt64(conn, args[1])
	if !ok {
		conn.WriteError(errMsgNotInteger)
		return
	}
	// 最小负数无法先取相反数再交给 incrBy。
	if decr == math.MinInt64 {
		conn.WriteError("ERR decrement would overflow")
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
	now := db.tenant.commandTime().UnixNano()
	if db.tenant.storageMode == StorageModeDiskKV {
		// 先读完再输出数组头，避免中途 I/O 失败时客户端收到残缺的 RESP 数组。
		values := make([][]byte, len(args))
		for i, key := range args {
			if !db.isKeyExpiredUnsafe(key, now) {
				values[i], _ = db.stringBytes(key)
			}
			if db.tenant.writeStorageError(conn) {
				return
			}
		}
		conn.WriteArray(len(values))
		for _, value := range values {
			if value == nil {
				conn.WriteNull()
			} else {
				conn.WriteBulk(value)
			}
		}
		return
	}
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
	s.applyMSet(conn, tenant, db, args, false)
}

// 同名参数以最后一个值为准，配额和磁盘批次都按去重后的键计算。
func (s *Server) applyMSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, nx bool) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	if tenant.writeStorageError(conn) {
		return
	}
	updates := make(map[string]string, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		if nx && db.entries[args[i]] != nil && !db.keyExpiredNowUnsafe(args[i]) {
			suppressEffect(conn)
			conn.WriteInt(0)
			return
		}
		updates[args[i]] = args[i+1]
	}

	var totalDelta int64
	keys := make([]string, 0, len(updates))
	for key, value := range updates {
		keys = append(keys, key)
		totalDelta += tenant.EstimateMemory(key, value) - db.estimateKeyMemoryUnsafe(key)
	}
	if !db.checkWriteRoomUnsafe(conn, totalDelta, keys...) {
		return
	}
	if err := db.setStringsUnsafe(updates); err != nil {
		conn.WriteError(errMsgDiskKV)
		return
	}
	if nx {
		recordEffect(conn, "MSET", args)
		conn.WriteInt(1)
	} else {
		conn.WriteString("OK")
	}
}
