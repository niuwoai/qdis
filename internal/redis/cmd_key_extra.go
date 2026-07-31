package redis

import (
	"math/rand"
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

// 本文件是键管理命令的补齐批：TTL 家族、重命名/复制、清库与杂项。
//
// 复制正确性提醒：EXPIRE/PEXPIRE 这类「相对时间」写命令必须在 AOF/复制流里
// 改写成绝对时刻（PEXPIREAT），见 normalizeForAOF——否则重放/从节点会以
// 应用时刻重新起算 TTL。本文件实现只管在线语义，归一化在 dispatch 层完成。

// applyExpireAt 把 key 的过期时刻设为 at；at 不晚于当前时刻则直接删除。
// 返回写回客户端的 0/1。
func (s *Server) applyExpireAt(conn redcon.Conn, db *RedisDB, key string, at time.Time) {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if _, exists := db.entries[key]; !exists {
		conn.WriteInt(0)
		return
	}
	if !at.After(time.Now()) {
		// 与 Redis 一致：过去的时间点等价于立即删除
		db.deleteKeyUnsafe(key)
	} else {
		db.setTTLUnsafe(key, at)
	}
	conn.WriteInt(1)
}

// cmdPExpire 处理 PEXPIRE（毫秒相对）
func (s *Server) cmdPExpire(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("PEXPIRE"))
		return
	}
	ms, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	s.applyExpireAt(conn, db, args[0], time.Now().Add(time.Duration(ms)*time.Millisecond))
}

// cmdExpireAt 处理 EXPIREAT（秒级绝对）
func (s *Server) cmdExpireAt(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("EXPIREAT"))
		return
	}
	sec, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	s.applyExpireAt(conn, db, args[0], time.Unix(sec, 0))
}

// cmdPExpireAt 处理 PEXPIREAT（毫秒级绝对）
func (s *Server) cmdPExpireAt(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("PEXPIREAT"))
		return
	}
	ms, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	s.applyExpireAt(conn, db, args[0], time.UnixMilli(ms))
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
	e, exists := db.entries[key]
	if !exists || !e.hasTTL() {
		conn.WriteInt(0)
		return
	}
	db.clearTTLUnsafe(key)
	conn.WriteInt(1)
}

// expireTimeReply 输出 EXPIRETIME/PEXPIRETIME 的三态结果
func expireTimeReply(conn redcon.Conn, db *RedisDB, key string, toUnit func(nano int64) int64) {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	e, exists := db.entries[key]
	switch {
	case !exists:
		conn.WriteInt(-2)
	case !e.hasTTL():
		conn.WriteInt(-1)
	default:
		conn.WriteInt64(toUnit(db.ttlKeys[key]))
	}
}

// cmdExpireTime 处理 EXPIRETIME（返回过期时刻的 Unix 秒）
func (s *Server) cmdExpireTime(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("EXPIRETIME"))
		return
	}
	expireTimeReply(conn, db, args[0], func(n int64) int64 { return n / int64(time.Second) })
}

// cmdPExpireTime 处理 PEXPIRETIME（返回过期时刻的 Unix 毫秒）
func (s *Server) cmdPExpireTime(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("PEXPIRETIME"))
		return
	}
	expireTimeReply(conn, db, args[0], func(n int64) int64 { return n / int64(time.Millisecond) })
}

// renameEntryUnsafe 把 src 条目改挂到 dst 名下。dst 已存在则先删。
// key 名参与固定成本计费（keyBaseSize 含名字长度），差额在此结清。
// 调用方必须已持有 tenant 写锁，且 src 必须存在。
func (db *RedisDB) renameEntryUnsafe(src, dst string) {
	if src == dst {
		return
	}
	if _, ok := db.entries[dst]; ok {
		db.deleteKeyUnsafe(dst)
	}
	e := db.entries[src]
	if e.valueType() == TypeString && db.tenant.storageMode == StorageModeDiskKV {
		value, _ := db.stringBytes(src)
		_ = db.tenant.diskKV.set(db.index, dst, value)
		_ = db.tenant.diskKV.delete(db.index, src)
	}
	delete(db.entries, src)
	if e.hasTTL() {
		expireAt := db.ttlKeys[src]
		delete(db.ttlKeys, src)
		db.ttlKeys[dst] = expireAt
	}
	// 迭代索引换名：下标不变，只改 order 里的名字
	db.setOrderKeyUnsafe(e.position(), dst)
	db.entries[dst] = e
	db.tenant.usedBytes += keyBaseSize(dst) - keyBaseSize(src)
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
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
	if _, exists := db.entries[args[0]]; !exists {
		conn.WriteError("ERR no such key")
		return
	}
	db.renameEntryUnsafe(args[0], args[1])
	conn.WriteString("OK")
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
	db.expireIfNeededUnsafe(args[1])
	if _, exists := db.entries[args[0]]; !exists {
		conn.WriteError("ERR no such key")
		return
	}
	if _, exists := db.entries[args[1]]; exists {
		conn.WriteInt(0)
		return
	}
	db.renameEntryUnsafe(args[0], args[1])
	conn.WriteInt(1)
}

// cloneValue 深拷贝一个条目的值。COPY 必须深拷贝：
// 两个 key 共享同一个容器指针的话，改一个会污染另一个。
func cloneValue(e *entry) (str string, obj any) {
	switch e.valueType() {
	case TypeString:
		// 必须复制：两个 entry 共享一块 buffer 时，各自 append 会写到同一个
		// 下标上互相踩掉（见 entry.buf 的不变式第 2 条）
		return string(e.buf), nil
	case TypeHash:
		src := e.obj.(map[string]string)
		m := make(map[string]string, len(src))
		for k, v := range src {
			m[k] = v
		}
		return "", m
	case TypeList:
		return "", ListFromSlice(e.obj.(*List).ToSlice())
	case TypeSet:
		src := e.obj.(map[string]struct{})
		m := make(map[string]struct{}, len(src))
		for k := range src {
			m[k] = struct{}{}
		}
		return "", m
	case TypeZSet:
		z := NewSortedSet()
		e.obj.(*SortedSet).Each(func(member string, score float64) bool {
			z.Add(member, score)
			return true
		})
		return "", z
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
					Name:          g.Name,
					LastDelivered: g.LastDelivered,
					EntriesRead:   g.EntriesRead,
					Pending:       make(map[StreamID]*StreamPending, len(g.Pending)),
					Consumers:     make(map[string]*StreamConsumer, len(g.Consumers)),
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
		return "", st
	}
	return "", nil
}

// cmdCopy 处理 COPY src dst [REPLACE]。不支持跨库 DB 选项。
func (s *Server) cmdCopy(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("COPY"))
		return
	}
	replace := false
	for _, opt := range args[2:] {
		switch {
		case equalsIgnoreCase(opt, "REPLACE"):
			replace = true
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}
	src, dst := args[0], args[1]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(src)
	db.expireIfNeededUnsafe(dst)
	e, exists := db.entries[src]
	if !exists {
		conn.WriteInt(0)
		return
	}
	expireAt := int64(0)
	if e.hasTTL() {
		expireAt = db.ttlKeys[src]
	}
	if _, dstExists := db.entries[dst]; dstExists && !replace {
		conn.WriteInt(0)
		return
	}

	newSize := db.estimateEntryMemoryUnsafe(dst, e) // 同值不同名的完整成本
	oldSize := db.estimateKeyMemoryUnsafe(dst)
	if !tenant.hasRoomUnsafe(newSize - oldSize) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	if _, dstExists := db.entries[dst]; dstExists {
		db.deleteKeyUnsafe(dst)
	}
	str, obj := cloneValue(e)
	if e.valueType() == TypeString && tenant.storageMode == StorageModeDiskKV {
		str, _ = db.stringVal(src)
	}
	ne := db.setKeyTypeUnsafe(dst, e.valueType())
	if e.valueType() == TypeString && tenant.storageMode == StorageModeDiskKV {
		_ = tenant.diskKV.set(db.index, dst, []byte(str))
	} else {
		ne.buf = exactBytes(str)
	}
	ne.obj = obj
	// 值的成本记账（setKeyTypeUnsafe 只记了 key 固定成本）
	tenant.usedBytes += newSize - keyBaseSize(dst)
	if expireAt != 0 {
		// newSize 已含 TTL 固定成本，这里只恢复索引与标志，不能再重复收费。
		ne.setHasTTL(true)
		db.ttlKeys[dst] = expireAt
	}
	conn.WriteInt(1)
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
	db.flushDBUnsafe()
	tenant.mu.Unlock()
	// 整库清空会影响所有被监视的 key；spec 无法列出它们，这里全量作废
	tenant.watch.touchAll()
	conn.WriteString("OK")
}

// cmdFlushAll 处理 FLUSHALL（该租户全部 16 个逻辑库）
func (s *Server) cmdFlushAll(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) > 1 {
		conn.WriteError(errWrongArgs("FLUSHALL"))
		return
	}
	tenant.mu.Lock()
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
