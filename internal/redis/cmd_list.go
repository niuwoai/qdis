package redis

import (
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// listForRead 在读锁下取出列表，并处理过期与类型校验。
// 返回 nil 表示响应已写出，调用方应直接返回。
func (s *Server) listForRead(conn redcon.Conn, db *RedisDB, key string, empty func()) *List {
	if db.keyExpiredNowUnsafe(key) {
		empty()
		return nil
	}
	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return nil
	}
	list, ok := db.listVal(key)
	if !ok {
		empty()
		return nil
	}
	return list
}

// listForWrite 在写锁下取出列表；create 为真时不存在会新建。
// 返回 nil 表示响应已写出，调用方应直接返回。
func (s *Server) listForWrite(conn redcon.Conn, db *RedisDB, key string, create bool, empty func()) *List {
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return nil
	}
	list, ok := db.listVal(key)
	if ok {
		return list
	}
	if !create {
		empty()
		return nil
	}
	return NewList()
}

// attachList 把新建的列表挂进 keyspace；已存在则只维护类型登记。
func (db *RedisDB) attachList(key string, list *List) {
	if _, ok := db.listVal(key); !ok {
		db.setKeyTypeUnsafe(key, TypeList).obj = list
	}
}

// releaseListIfEmpty 列表被清空后删除整个 key，与 Redis 一致。
func (db *RedisDB) releaseListIfEmpty(key string, list *List) {
	if list.Len() == 0 {
		db.dropEmptyCollectionUnsafe(key)
	}
}

// push 是 LPUSH / RPUSH 的共同实现。
func (s *Server) push(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, front bool, cmdName string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs(cmdName))
		return
	}
	key, values := args[0], args[1:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list := s.listForWrite(conn, db, key, true, nil)
	if list == nil {
		return
	}

	var delta int64
	for _, v := range values {
		delta += listElementSize(v)
	}
	if !tenant.hasRoomExceptUnsafe(db.newKeyBaseCharge(key)+delta, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	if front {
		list.PushFront(values...)
	} else {
		list.PushBack(values...)
	}
	db.attachList(key, list)
	tenant.usedBytes += delta
	// 仍在写锁内唤醒：对等待者而言「元素入列」与「被唤醒」是原子的
	db.signalListReady(key, len(values))
	conn.WriteInt(list.Len())
}

// cmdLPush 处理 LPUSH 命令
func (s *Server) cmdLPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.push(conn, tenant, db, args, true, "LPUSH")
}

// cmdRPush 处理 RPUSH 命令
func (s *Server) cmdRPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.push(conn, tenant, db, args, false, "RPUSH")
}

// pop 是 LPOP / RPOP 的共同实现，支持可选的 count 参数（Redis 6.2）。
func (s *Server) pop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, front bool, cmdName string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError(errWrongArgs(cmdName))
		return
	}
	key := args[0]

	count, hasCount := 1, false
	if len(args) == 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		if n < 0 {
			conn.WriteError("ERR value is out of range, must be positive")
			return
		}
		count, hasCount = n, true
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	// key 不存在时，带不带 count 都回 nil（Redis 6.2 语义）
	list := s.listForWrite(conn, db, key, false, func() { conn.WriteNull() })
	if list == nil {
		return
	}

	popped := make([]string, 0, count)
	var freed int64
	for i := 0; i < count; i++ {
		var v string
		var ok bool
		if front {
			v, ok = list.PopFront()
		} else {
			v, ok = list.PopBack()
		}
		if !ok {
			break
		}
		popped = append(popped, v)
		freed += listElementSize(v)
	}

	s.releaseList(tenant, db, key, list, freed)

	if !hasCount {
		if len(popped) == 0 {
			conn.WriteNull()
			return
		}
		conn.WriteBulkString(popped[0])
		return
	}
	conn.WriteArray(len(popped))
	for _, v := range popped {
		conn.WriteBulkString(v)
	}
}

// releaseList 归还内存计量并在列表清空时删除 key。
func (s *Server) releaseList(tenant *TenantStore, db *RedisDB, key string, list *List, freed int64) {
	tenant.usedBytes -= freed
	if tenant.usedBytes < 0 {
		tenant.usedBytes = 0
	}
	db.releaseListIfEmpty(key, list)
}

// cmdLPop 处理 LPOP 命令
func (s *Server) cmdLPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.pop(conn, tenant, db, args, true, "LPOP")
}

// cmdRPop 处理 RPOP 命令
func (s *Server) cmdRPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.pop(conn, tenant, db, args, false, "RPOP")
}

// cmdLRange 处理 LRANGE 命令
func (s *Server) cmdLRange(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("LRANGE"))
		return
	}
	start, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	stop, err := strconv.Atoi(args[2])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	list := s.listForRead(conn, db, args[0], func() { conn.WriteArray(0) })
	if list == nil {
		return
	}
	values := list.Range(start, stop)
	conn.WriteArray(len(values))
	for _, v := range values {
		conn.WriteBulkString(v)
	}
}

// cmdLLen 处理 LLEN 命令
func (s *Server) cmdLLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("LLEN"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	list := s.listForRead(conn, db, args[0], func() { conn.WriteInt(0) })
	if list == nil {
		return
	}
	conn.WriteInt(list.Len())
}

// cmdLIndex 处理 LINDEX 命令
func (s *Server) cmdLIndex(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("LINDEX"))
		return
	}
	idx, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	list := s.listForRead(conn, db, args[0], func() { conn.WriteNull() })
	if list == nil {
		return
	}
	v, ok := list.At(idx)
	if !ok {
		conn.WriteNull()
		return
	}
	conn.WriteBulkString(v)
}

// cmdLSet 处理 LSET 命令
func (s *Server) cmdLSet(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("LSET"))
		return
	}
	idx, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	value := args[2]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list := s.listForWrite(conn, db, args[0], false,
		func() { conn.WriteError("ERR no such key") })
	if list == nil {
		return
	}

	old, ok := list.At(idx)
	if !ok {
		conn.WriteError("ERR index out of range")
		return
	}
	delta := listElementSize(value) - listElementSize(old)
	if delta > 0 && !tenant.hasRoomExceptUnsafe(delta, db, args[0]) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	list.Set(idx, value)
	tenant.usedBytes += delta
	conn.WriteString("OK")
}

// cmdLTrim 处理 LTRIM 命令
func (s *Server) cmdLTrim(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("LTRIM"))
		return
	}
	start, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	stop, err := strconv.Atoi(args[2])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	key := args[0]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list := s.listForWrite(conn, db, key, false, func() { conn.WriteString("OK") })
	if list == nil {
		return
	}

	// 裁掉的元素可能在头部也可能在尾部，按前后总量差值计算
	var freed int64
	list.Each(func(v string) bool {
		freed += listElementSize(v)
		return true
	})
	list.Trim(start, stop)
	list.Each(func(v string) bool {
		freed -= listElementSize(v)
		return true
	})

	s.releaseList(tenant, db, key, list, freed)
	conn.WriteString("OK")
}

// cmdLRem 处理 LREM 命令
func (s *Server) cmdLRem(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError(errWrongArgs("LREM"))
		return
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	key, value := args[0], args[2]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list := s.listForWrite(conn, db, key, false, func() { conn.WriteInt(0) })
	if list == nil {
		return
	}

	removed := list.Remove(count, value)
	s.releaseList(tenant, db, key, list, int64(removed)*listElementSize(value))
	conn.WriteInt(removed)
}

// cmdLInsert 处理 LINSERT 命令
func (s *Server) cmdLInsert(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 4 {
		conn.WriteError(errWrongArgs("LINSERT"))
		return
	}
	var before bool
	switch strings.ToUpper(args[1]) {
	case "BEFORE":
		before = true
	case "AFTER":
		before = false
	default:
		conn.WriteError(errMsgSyntax)
		return
	}
	key, pivot, value := args[0], args[2], args[3]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	list := s.listForWrite(conn, db, key, false, func() {
		suppressEffect(conn)
		conn.WriteInt(0)
	})
	if list == nil {
		return
	}
	// 未命中 pivot 时不会插入，必须在可能触发淘汰的配额检查之前返回。
	if len(list.Positions(pivot, 1, 1, 0)) == 0 {
		suppressEffect(conn)
		conn.WriteInt(-1)
		return
	}
	delta := listElementSize(value)
	if !tenant.hasRoomExceptUnsafe(delta, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	n := list.Insert(before, pivot, value)
	tenant.usedBytes += delta
	conn.WriteInt(n)
}

// cmdLPos 处理 LPOS 命令
func (s *Server) cmdLPos(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("LPOS"))
		return
	}
	key, value := args[0], args[1]

	rank, count, maxlen := 1, 0, 0
	hasCount := false
	for i := 2; i < len(args); i++ {
		if i+1 >= len(args) {
			conn.WriteError(errMsgSyntax)
			return
		}
		n, err := strconv.Atoi(args[i+1])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		switch strings.ToUpper(args[i]) {
		case "RANK":
			if n == 0 {
				conn.WriteError("ERR RANK can't be zero")
				return
			}
			rank = n
		case "COUNT":
			if n < 0 {
				conn.WriteError("ERR COUNT can't be negative")
				return
			}
			count, hasCount = n, true
		case "MAXLEN":
			if n < 0 {
				conn.WriteError("ERR MAXLEN can't be negative")
				return
			}
			maxlen = n
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
		i++
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	empty := func() {
		if hasCount {
			conn.WriteArray(0)
		} else {
			conn.WriteNull()
		}
	}
	list := s.listForRead(conn, db, key, empty)
	if list == nil {
		return
	}

	// 不带 COUNT 时只要第一个匹配
	want := count
	if !hasCount {
		want = 1
	}
	positions := list.Positions(value, rank, want, maxlen)

	if !hasCount {
		if len(positions) == 0 {
			conn.WriteNull()
			return
		}
		conn.WriteInt(positions[0])
		return
	}
	conn.WriteArray(len(positions))
	for _, p := range positions {
		conn.WriteInt(p)
	}
}

// cmdRPopLPush 处理 RPOPLPUSH 命令
func (s *Server) cmdRPopLPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("RPOPLPUSH"))
		return
	}
	s.moveBetweenLists(conn, tenant, db, args[0], args[1], false, true)
}

// parseListSide 解析 LEFT / RIGHT 方向参数，返回「是否为头部」。
func parseListSide(arg string) (bool, bool) {
	switch strings.ToUpper(arg) {
	case "LEFT":
		return true, true
	case "RIGHT":
		return false, true
	}
	return false, false
}

// cmdLMove 处理 LMOVE 命令
func (s *Server) cmdLMove(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 4 {
		conn.WriteError(errWrongArgs("LMOVE"))
		return
	}
	fromFront, ok := parseListSide(args[2])
	if !ok {
		conn.WriteError(errMsgSyntax)
		return
	}
	toFront, ok := parseListSide(args[3])
	if !ok {
		conn.WriteError(errMsgSyntax)
		return
	}
	s.moveBetweenLists(conn, tenant, db, args[0], args[1], fromFront, toFront)
}

// hasRoomForListMoveUnsafe 供普通和阻塞搬运共用。移动元素本身不增加用量，
// 只需预留新键的成本，并扣除源列表清空时一并释放的键和 TTL 开销。
// 调用方已持有租户写锁，且已完成两端的过期、类型和源非空检查。
func (db *RedisDB) hasRoomForListMoveUnsafe(srcKey, dstKey string, src *List) bool {
	if srcKey == dstKey {
		return true
	}
	delta := db.newKeyBaseCharge(dstKey)
	if src.Len() == 1 {
		delta -= keyBaseSize(srcKey)
		if db.entries[srcKey].hasTTL() {
			delta -= ttlOverheadBytes
		}
	}
	return db.tenant.hasRoomExceptUnsafe(delta, db, srcKey, dstKey)
}

// moveBetweenLists 是 RPOPLPUSH / LMOVE 的共同实现。
// 源与目的同为一个 key 时相当于列表内部的轮转，Redis 允许这种用法。
func (s *Server) moveBetweenLists(conn redcon.Conn, tenant *TenantStore, db *RedisDB, srcKey, dstKey string, fromFront, toFront bool) {
	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	db.expireIfNeededUnsafe(srcKey)
	db.expireIfNeededUnsafe(dstKey)
	if db.wrongTypeUnsafe(srcKey, TypeList) || db.wrongTypeUnsafe(dstKey, TypeList) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	src, ok := db.listVal(srcKey)
	if !ok || src.Len() == 0 {
		suppressEffect(conn)
		conn.WriteNull()
		return
	}
	if !db.hasRoomForListMoveUnsafe(srcKey, dstKey, src) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	var value string
	if fromFront {
		value, _ = src.PopFront()
	} else {
		value, _ = src.PopBack()
	}

	dst := src
	if dstKey != srcKey {
		if existing, found := db.listVal(dstKey); found {
			dst = existing
		} else {
			dst = NewList()
		}
	}
	if toFront {
		dst.PushFront(value)
	} else {
		dst.PushBack(value)
	}

	if dstKey != srcKey {
		db.attachList(dstKey, dst)
		// 源列表可能因这次弹出而清空
		db.releaseListIfEmpty(srcKey, src)
	}
	db.signalListReady(dstKey, 1)
	conn.WriteBulkString(value)
}
