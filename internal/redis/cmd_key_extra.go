package redis

import (
	"math"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// 本文件是键管理命令的补齐批：TTL 家族、重命名/复制、清库与杂项。
//
// 复制正确性提醒：EXPIRE/PEXPIRE 这类「相对时间」写命令必须在 AOF/复制流里
// 记录实际的绝对时刻（PEXPIREAT）或删除效果，避免从回放时刻重新起算 TTL。

type expireOptions struct{ nx, xx, gt, lt bool }

func parseExpireOptions(args []string) (expireOptions, string) {
	var opts expireOptions
	for _, arg := range args {
		switch {
		case equalsIgnoreCase(arg, "NX"):
			opts.nx = true
		case equalsIgnoreCase(arg, "XX"):
			opts.xx = true
		case equalsIgnoreCase(arg, "GT"):
			opts.gt = true
		case equalsIgnoreCase(arg, "LT"):
			opts.lt = true
		default:
			return opts, "ERR Unsupported option " + arg
		}
	}
	if opts.nx && (opts.xx || opts.gt || opts.lt) {
		return opts, "ERR NX and XX, GT or LT options at the same time are not compatible"
	}
	if opts.gt && opts.lt {
		return opts, "ERR GT and LT options at the same time are not compatible"
	}
	return opts, ""
}

func (opts expireOptions) matches(hasTTL bool, currentMS, atMS int64) bool {
	if !hasTTL {
		// 持久键的过期时刻视为正无穷，LT 可命中，XX 和 GT 都不能命中。
		return !opts.xx && !opts.gt
	}
	return !opts.nx && (!opts.gt || atMS > currentMS) && (!opts.lt || atMS < currentMS)
}

// 先在毫秒域内换算、比较。未来时刻还须能无损存入 ttlKeys 的 int64 纳秒，
// 过去时刻只用于条件判断和删除，无需转为 time.Duration 或 UnixNano。
func expireAtMillis(cmd string, n, nowMS int64) (int64, bool) {
	const millisPerSecond = int64(time.Second / time.Millisecond)
	if cmd == "EXPIRE" || cmd == "EXPIREAT" {
		if n > math.MaxInt64/millisPerSecond || n < math.MinInt64/millisPerSecond {
			return 0, false
		}
		n *= millisPerSecond
	}
	if cmd == "EXPIRE" || cmd == "PEXPIRE" {
		var ok bool
		n, ok = checkedAddInt64(nowMS, n)
		if !ok {
			return 0, false
		}
	}
	return n, n <= math.MaxInt64/int64(time.Millisecond)
}

func (s *Server) applyExpire(conn redcon.Conn, db *RedisDB, cmd string, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs(cmd))
		return
	}
	opts, msg := parseExpireOptions(args[2:])
	if msg != "" {
		conn.WriteError(msg)
		return
	}
	n, ok := parseCommandInt64(conn, args[1])
	if !ok {
		conn.WriteError(errMsgNotInteger)
		return
	}

	key := args[0]
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	nowMS := db.tenant.commandTime().UnixMilli()
	atMS, ok := expireAtMillis(cmd, n, nowMS)
	if !ok {
		conn.WriteError("ERR invalid expire time in '" + strings.ToLower(cmd) + "' command")
		return
	}
	db.expireIfNeededUnsafe(key)
	if db.tenant.writeStorageError(conn) {
		return
	}
	current, hasTTL := db.ttlKeys[key]
	if db.entries[key] == nil || !opts.matches(hasTTL, current/int64(time.Millisecond), atMS) {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	if atMS <= nowMS {
		if !db.deleteKeyUnsafe(key) {
			conn.WriteError(errMsgDiskKV)
			return
		}
		recordEffect(conn, "DEL", []string{key})
	} else {
		var delta int64
		if !hasTTL {
			delta = ttlOverheadBytes
		}
		if !db.checkWriteRoomUnsafe(conn, delta, key) {
			return
		}
		db.setTTLUnsafe(key, time.UnixMilli(atMS))
		recordEffect(conn, "PEXPIREAT", []string{key, strconv.FormatInt(atMS, 10)})
	}
	conn.WriteInt(1)
}

func (s *Server) cmdPExpire(conn redcon.Conn, db *RedisDB, args []string) {
	s.applyExpire(conn, db, "PEXPIRE", args)
}

func (s *Server) cmdExpireAt(conn redcon.Conn, db *RedisDB, args []string) {
	s.applyExpire(conn, db, "EXPIREAT", args)
}

func (s *Server) cmdPExpireAt(conn redcon.Conn, db *RedisDB, args []string) {
	s.applyExpire(conn, db, "PEXPIREAT", args)
}

// cmdPersist 处理 PERSIST：移除 TTL，返回是否真的移除了
func (s *Server) cmdPersist(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("PERSIST"))
		return
	}
	key := args[0]
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.tenant.writeStorageError(conn) {
		return
	}
	e, exists := db.entries[key]
	if !exists || !e.hasTTL() {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	db.clearTTLUnsafe(key)
	conn.WriteInt(1)
}

func (s *Server) cmdExpireTime(conn redcon.Conn, db *RedisDB, args []string) {
	ttlReply(conn, db, "EXPIRETIME", args)
}

func (s *Server) cmdPExpireTime(conn redcon.Conn, db *RedisDB, args []string) {
	ttlReply(conn, db, "PEXPIRETIME", args)
}

// moveEntryUnsafe 在同一租户写锁下完成 RENAME 和 MOVE。磁盘先原子提交，
// 再迁移原条目及 TTL。失败时两边的值、索引和账目都不变。
func (db *RedisDB) moveEntryUnsafe(conn redcon.Conn, src string, target *RedisDB, dst string) bool {
	if db == target && src == dst {
		return true
	}
	e, old := db.entries[src], target.entries[dst]
	var value []byte
	disk := db.tenant.storageMode == StorageModeDiskKV
	if disk && e.valueType() == TypeString {
		var ok bool
		value, ok = db.stringBytes(src)
		if !ok {
			conn.WriteError(errMsgDiskKV)
			return false
		}
	}
	baseDelta := keyBaseSize(dst) - keyBaseSize(src)
	if delta := baseDelta - target.estimateKeyMemoryUnsafe(dst); delta > 0 && !db.checkWriteRoomUnsafe(conn, delta, src, dst) {
		return false
	}
	if disk {
		var err error
		switch {
		case e.valueType() == TypeString:
			err = db.tenant.diskKV.move(db.index, src, target.index, dst, value)
		case old != nil && old.valueType() == TypeString:
			err = db.tenant.diskKV.delete(target.index, dst)
		}
		if err != nil {
			conn.WriteError(errMsgDiskKV)
			return false
		}
	}
	if old != nil && db == target {
		// 覆盖已有目标时只摘掉源槽，目标仍在未扫描前缀内或已经扫描过。
		// 摘掉源槽可能移动尾部目标，必须随后再取 old.position()。
		e.keepScanOrder(old)
		db.unlinkKeyOrderUnsafe(e)
		e.setPosition(old.position())
		db.tenant.usedBytes -= db.estimateEntryMemoryUnsafe(dst, old)
		delete(db.ttlKeys, dst)
	} else if old != nil {
		target.removeEntryUnsafe(dst, old)
	}
	delete(db.entries, src)
	if e.hasTTL() {
		target.ttlKeys[dst] = db.ttlKeys[src]
		delete(db.ttlKeys, src)
	}
	if db == target {
		db.setOrderKeyUnsafe(e.position(), dst)
	} else {
		db.unlinkKeyOrderUnsafe(e)
		e.setPosition(len(target.order))
		target.appendOrderKeyUnsafe(dst)
	}
	target.entries[dst] = e
	if e.valueType() == TypeStream {
		db.signalStream(src)
	}
	target.signalStream(dst)
	db.tenant.usedBytes += baseDelta
	return true
}

// cmdRename 处理 RENAME
func (s *Server) cmdRename(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("RENAME"))
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if tenant.writeStorageError(conn) {
		return
	}
	if _, exists := db.entries[args[0]]; !exists {
		conn.WriteError("ERR no such key")
		return
	}
	if db.moveEntryUnsafe(conn, args[0], db, args[1]) {
		conn.WriteString("OK")
	}
}

// cmdRenameNX 处理 RENAMENX：目标已存在则不动，返回 0
func (s *Server) cmdRenameNX(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("RENAMENX"))
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if tenant.writeStorageError(conn) {
		return
	}
	if _, exists := db.entries[args[0]]; !exists {
		conn.WriteError("ERR no such key")
		return
	}
	if _, exists := db.entries[args[1]]; exists && !db.keyExpiredNowUnsafe(args[1]) {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	if db.moveEntryUnsafe(conn, args[0], db, args[1]) {
		conn.WriteInt(1)
	}
}

// cloneValue 深拷贝一个条目的值。COPY 必须深拷贝：
// 两个 key 共享同一个容器指针的话，改一个会污染另一个。
func (db *RedisDB) cloneValue(key string, e *entry) (any, bool) {
	switch e.valueType() {
	case TypeString:
		// stringVal 同时处理磁盘读取与可增长内存缓冲的深拷贝。
		return db.stringVal(key)
	case TypeHash:
		src := e.hashIndex().dict
		m := make(map[string]string, len(src))
		for k, v := range src {
			m[k] = v
		}
		return m, true
	case TypeList:
		return ListFromSlice(e.obj.(*List).ToSlice()), true
	case TypeSet:
		src := e.setIndex().dict
		m := make(map[string]struct{}, len(src))
		for k := range src {
			m[k] = struct{}{}
		}
		return m, true
	case TypeZSet:
		z := NewSortedSet()
		e.obj.(*SortedSet).Each(func(member string, score float64) bool {
			z.Add(member, score)
			return true
		})
		return z, true
	case TypeStream:
		src := e.obj.(*Stream)
		st := &Stream{
			Entries:      make([]StreamEntry, len(src.Entries)),
			LastID:       src.LastID,
			MaxDeletedID: src.MaxDeletedID,
			EntriesAdded: src.EntriesAdded,
		}
		for i, se := range src.Entries {
			st.Entries[i] = StreamEntry{ID: se.ID, Fields: append([]string(nil), se.Fields...)}
		}
		// 消费组一并深拷贝：COPY 出来的流若与源共享 PEL，
		// 在其中一份上 XACK 会把另一份的待确认记录也抹掉
		if len(src.Groups) > 0 {
			st.Groups = make(map[string]*StreamGroup, len(src.Groups))
			for name, g := range src.Groups {
				ng := &StreamGroup{
					Name:             g.Name,
					LastDelivered:    g.LastDelivered,
					EntriesRead:      g.EntriesRead,
					EntriesReadValid: g.EntriesReadValid,
					Pending:          make(map[StreamID]*StreamPending, len(g.Pending)),
					Consumers:        make(map[string]*StreamConsumer, len(g.Consumers)),
				}
				for id, p := range g.Pending {
					cp := *p
					ng.Pending[id] = &cp
				}
				for cname, c := range g.Consumers {
					nc := &StreamConsumer{
						Name: c.Name, SeenTime: c.SeenTime, ActiveTime: c.ActiveTime,
						Pending: make(map[StreamID]struct{}, len(c.Pending)),
					}
					for id := range c.Pending {
						nc.Pending[id] = struct{}{}
					}
					ng.Consumers[cname] = nc
				}
				st.Groups[name] = ng
			}
		}
		return st, true
	}
	return nil, false
}

// 空的 STORE 只传播实际删除。目标本就不存在时保持 WATCH 和日志不变。
func (db *RedisDB) storeEmptyUnsafe(conn redcon.Conn, dst string) {
	if db.entries[dst] == nil {
		suppressEffect(conn)
	} else if !db.deleteKeyUnsafe(dst) {
		conn.WriteError(errMsgDiskKV)
		return
	} else {
		recordEffect(conn, "DEL", []string{dst})
	}
	conn.WriteInt(0)
}

// COPY、RESTORE 和 STORE 共用整值替换。额外依赖键位于当前库，跨库源按条目保护。
func (db *RedisDB) replaceValueUnsafe(conn redcon.Conn, key string, typ valueType, value any, expireAt int64, source *entry, dependencies ...string) bool {
	newSize := db.tenant.EstimateMemory(key, value)
	oldSize := db.estimateKeyMemoryUnsafe(key)
	delta := newSize - oldSize
	if expireAt != 0 {
		delta += ttlOverheadBytes
	}
	protected := append([]string{key}, dependencies...)
	if !db.checkRoomWithSourceUnsafe(conn, delta, source, protected...) {
		return false
	}
	if typ == TypeString {
		if err := db.setStringEntryUnsafe(key, value.(string)); err != nil {
			conn.WriteError(errMsgDiskKV)
			return false
		}
	} else {
		// 整值覆盖保留原槽，避免把仍然存在的目标移到已扫描的尾部。
		old := db.entries[key]
		if old != nil {
			if old.valueType() == TypeString && db.tenant.storageMode == StorageModeDiskKV {
				if err := db.tenant.diskKV.delete(db.index, key); err != nil {
					conn.WriteError(errMsgDiskKV)
					return false
				}
			}
			delete(db.ttlKeys, key)
			db.entries[key] = newEntry(old.position(), typ, currentLRUClock())
			db.tenant.usedBytes += newSize - oldSize
		} else {
			db.setKeyTypeUnsafe(key, typ)
			db.tenant.usedBytes += newSize - keyBaseSize(key)
		}
		e := db.entries[key]
		e.setObject(value)
		e.keepScanOrder(old)
		if old != nil && (typ == TypeStream || old.valueType() == TypeStream) {
			db.signalStream(key)
		}
	}
	if expireAt != 0 {
		db.setTTLUnsafe(key, time.Unix(0, expireAt))
	}
	return true
}

// cmdCopy 的 DB 选项只改变目标，不改变连接或事务当前选择的库。
func (s *Server) cmdCopy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("COPY"))
		return
	}
	replace, index := false, db.index
	for i := 2; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "REPLACE"):
			replace = true
		case equalsIgnoreCase(args[i], "DB") && i+1 < len(args):
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || strconv.Itoa(n) != args[i] {
				conn.WriteError(errMsgNotInteger)
				return
			}
			index = n
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}
	if index < 0 || index >= NumDBs {
		conn.WriteError("ERR DB index is out of range")
		return
	}
	target := tenant.GetDB(index)
	src, dst := args[0], args[1]
	if db == target && src == dst {
		conn.WriteError("ERR source and destination objects are the same")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(src)
	if tenant.writeStorageError(conn) {
		return
	}
	e, exists := db.entries[src]
	if !exists || (!replace && target.entries[dst] != nil && !target.keyExpiredNowUnsafe(dst)) {
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	value, ok := db.cloneValue(src, e)
	if !ok {
		if !tenant.writeStorageError(conn) {
			conn.WriteError(ErrMsgWrongType)
		}
		return
	}
	if target.replaceValueUnsafe(conn, dst, e.valueType(), value, db.ttlKeys[src], e) {
		tenant.watch.touch(index, []string{dst})
		if tenant.maintainLRU() {
			db.touchLRUUnsafe(src)
			target.touchLRUUnsafe(dst)
		}
		conn.WriteInt(1)
	}
}

// cmdTouch 处理 TOUCH：更新访问时间，返回存在的 key 数
func (s *Server) cmdTouch(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("TOUCH"))
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	now := time.Now().UnixNano()
	count := 0
	for _, key := range args {
		if db.isKeyExpiredUnsafe(key, now) {
			continue
		}
		if e, ok := db.entries[key]; ok {
			e.lru = currentLRUClock()
			count++
		}
	}
	conn.WriteInt(count)
}

// cmdRandomKey 处理 RANDOMKEY：随机返回一个未过期的 key
func (s *Server) cmdRandomKey(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 0 {
		conn.WriteError(errWrongArgs("RANDOMKEY"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	total := len(db.order)
	if total == 0 {
		conn.WriteNull()
		return
	}
	now := time.Now().UnixNano()
	// 抽样跳过已过期的 key；连续命中过期视作运气不好，放弃而不是 O(N) 扫描
	for i := 0; i < 16; i++ {
		key := db.orderKeyUnsafe(rand.Intn(total))
		if !db.isKeyExpiredUnsafe(key, now) {
			conn.WriteBulkString(key)
			return
		}
	}
	conn.WriteNull()
}

// flushDBUnsafe 清空一个逻辑库并结清账面。调用方必须已持有 tenant 写锁。
func (db *RedisDB) flushDBUnsafe() int {
	n := len(db.entries)
	var freed int64
	for key, e := range db.entries {
		if e.valueType() == TypeStream {
			db.signalStream(key)
		}
		freed += db.estimateEntryMemoryUnsafe(key, e)
	}
	db.entries = make(map[string]*entry)
	db.ttlKeys = make(map[string]int64)
	db.order = nil
	db.orderKeyLens = nil
	db.longOrderKeyLens = nil
	db.tinyValues = nil
	db.tenant.usedBytes -= freed
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
	return n
}

// cmdFlushDB 处理 FLUSHDB（仅当前逻辑库）
func (s *Server) cmdFlushDB(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) > 1 {
		conn.WriteError(errWrongArgs("FLUSHDB"))
		return
	}
	tenant.mu.Lock()
	if tenant.storageMode == StorageModeDiskKV {
		if err := tenant.diskKV.clearDB(db.index); err != nil {
			tenant.mu.Unlock()
			conn.WriteError(errMsgDiskKV)
			return
		}
	}
	db.flushDBUnsafe()
	tenant.mu.Unlock()
	// 其他逻辑库的同名键不受 FLUSHDB 影响。
	tenant.watch.touchDB(db.index)
	conn.WriteString("OK")
}

// cmdFlushAll 处理 FLUSHALL（该租户全部 16 个逻辑库）
func (s *Server) cmdFlushAll(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) > 1 {
		conn.WriteError(errWrongArgs("FLUSHALL"))
		return
	}
	tenant.mu.Lock()
	if tenant.storageMode == StorageModeDiskKV {
		if err := tenant.diskKV.clearAll(); err != nil {
			tenant.mu.Unlock()
			conn.WriteError(errMsgDiskKV)
			return
		}
	}
	for i := 0; i < NumDBs; i++ {
		tenant.dbs[i].flushDBUnsafe()
	}
	tenant.mu.Unlock()
	tenant.watch.touchAll()
	conn.WriteString("OK")
}

// equalsIgnoreCase 只处理 ASCII，避免为选项比较引入 strings.EqualFold 之外的分配
func equalsIgnoreCase(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}
