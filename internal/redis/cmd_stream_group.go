package redis

import (
	"math"
	"strconv"

	"github.com/tidwall/btree"
	"github.com/tidwall/redcon"
)

// Stream 消费组：XGROUP / XREADGROUP / XACK / XPENDING / XCLAIM /
// XAUTOCLAIM / XINFO。
//
// 与本地时钟相关的投递和认领统一由 commitStreamChanges 安装和记录。
// 回放使用绝对时刻与最终归属，不重新计算消息是否满足最短空闲时间。

// requireGroup 取出流与消费组，任一不存在时写回 NOGROUP 并返回 false。
// suffix 用于补上 XREADGROUP 特有的那段后缀。
func requireGroup(conn redcon.Conn, db *RedisDB, key, group, suffix string) (*Stream, *StreamGroup, bool) {
	if db.wrongTypeUnsafe(key, TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return nil, nil, false
	}
	var stream *Stream
	if !db.keyExpiredNowUnsafe(key) {
		stream, _ = db.streamVal(key)
	}
	if stream != nil {
		if g, ok := stream.group(group); ok {
			return stream, g, true
		}
	}
	conn.WriteError("NOGROUP No such key '" + key + "' or consumer group '" + group + "'" + suffix)
	return nil, nil, false
}

// cmdXGroup 处理 XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER
func (s *Server) cmdXGroup(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("XGROUP"))
		return
	}
	sub := args[0]

	if equalsIgnoreCase(sub, "HELP") {
		suppressEffect(conn)
		writeSimpleHelp(conn, "XGROUP", []string{
			"CREATE <key> <groupname> <id|$> [MKSTREAM] [ENTRIESREAD entries-read]",
			"SETID <key> <groupname> <id|$> [ENTRIESREAD entries-read]",
			"DESTROY <key> <groupname>",
			"CREATECONSUMER <key> <groupname> <consumer>",
			"DELCONSUMER <key> <groupname> <consumer>",
		})
		return
	}
	// 子命令名与它自己的参数个数要在碰 key 之前校验完。
	// Redis 就是这个顺序：`XGROUP DESTROY k` 报的是参数个数错误，
	// 而不是「key 不存在」——先查 key 会把这两类错误报反。
	if errMsg := checkXGroupArity(sub, len(args)); errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	key, group := args[1], args[2]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	switch {
	case equalsIgnoreCase(sub, "CREATE"):
		s.xgroupCreate(conn, tenant, db, key, group, args)
	case equalsIgnoreCase(sub, "SETID"):
		s.xgroupSetID(conn, db, key, group, args)
	case equalsIgnoreCase(sub, "DESTROY"):
		stream, ok := db.streamVal(key)
		if !ok {
			suppressEffect(conn)
			conn.WriteInt(0)
			return
		}
		g, has := stream.group(group)
		if !has {
			suppressEffect(conn)
			conn.WriteInt(0)
			return
		}
		tenant.usedBytes -= streamGroupSize(g)
		delete(stream.Groups, group)
		db.signalStream(key)
		conn.WriteInt(1)
	case equalsIgnoreCase(sub, "CREATECONSUMER"):
		if len(args) != 4 {
			conn.WriteError(errWrongArgs("XGROUP|CREATECONSUMER"))
			return
		}
		_, g, ok := requireGroup(conn, db, key, group, "")
		if !ok {
			return
		}
		if g.Consumers[args[3]] != nil {
			suppressEffect(conn)
			conn.WriteInt(0)
			return
		}
		if commitStreamChanges(conn, tenant, db, newStreamGroupChange(key, g, args[3], nowMillis())) {
			conn.WriteInt(1)
		}
	case equalsIgnoreCase(sub, "DELCONSUMER"):
		if len(args) != 4 {
			conn.WriteError(errWrongArgs("XGROUP|DELCONSUMER"))
			return
		}
		_, g, ok := requireGroup(conn, db, key, group, "")
		if !ok {
			return
		}
		c, exists := g.Consumers[args[3]]
		if !exists {
			suppressEffect(conn)
			conn.WriteInt(0)
			return
		}
		// 删除消费者同时退还其名下仍在组 PEL 中的记录。
		pending := 0
		for id := range c.Pending {
			if p := g.Pending[id]; p != nil && p.Consumer == c.Name {
				g.removePending(id)
				pending++
			}
		}
		delete(g.Consumers, args[3])
		tenant.usedBytes -= streamConsumerSize(c.Name) + streamPendingSize(pending)
		conn.WriteInt(pending)
	default:
		conn.WriteError(errUnknownSubcommand(sub, "XGROUP"))
	}
}

func (s *Server) xgroupCreate(conn redcon.Conn, tenant *TenantStore, db *RedisDB, key, group string, args []string) {
	if len(args) < 4 {
		conn.WriteError(errWrongArgs("XGROUP|CREATE"))
		return
	}
	mkStream := false
	var entriesRead int64
	entriesReadGiven := false
	for i := 4; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "MKSTREAM"):
			mkStream = true
		case equalsIgnoreCase(args[i], "ENTRIESREAD") && i+1 < len(args):
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			entriesRead, entriesReadGiven = n, true
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	stream, exists := db.streamVal(key)
	if !exists {
		if !mkStream {
			conn.WriteError("ERR The XGROUP subcommand requires the key to exist. " +
				"Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
			return
		}
		stream = &Stream{}
	}

	startID, errMsg := resolveGroupID(stream, args[3])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if _, has := stream.group(group); has {
		conn.WriteError("BUSYGROUP Consumer Group name already exists")
		return
	}
	charge := streamGroupBaseSize(group)
	if !tenant.hasRoomExceptUnsafe(db.newKeyBaseCharge(key)+charge, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}
	if !exists {
		db.setKeyTypeUnsafe(key, TypeStream).obj = stream
	}
	tenant.usedBytes += charge
	if stream.Groups == nil {
		stream.Groups = make(map[string]*StreamGroup)
	}
	stream.Groups[group] = &StreamGroup{
		Name:             group,
		LastDelivered:    startID,
		EntriesRead:      entriesRead,
		EntriesReadValid: entriesReadGiven,
		Pending:          make(map[StreamID]*StreamPending),
		Consumers:        make(map[string]*StreamConsumer),
	}
	conn.WriteString("OK")
}

func (s *Server) xgroupSetID(conn redcon.Conn, db *RedisDB, key, group string, args []string) {
	if len(args) < 4 {
		conn.WriteError(errWrongArgs("XGROUP|SETID"))
		return
	}
	stream, g, ok := requireGroup(conn, db, key, group, "")
	if !ok {
		return
	}
	id, errMsg := resolveGroupID(stream, args[3])
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	read, valid := g.EntriesRead, g.EntriesReadValid
	for i := 4; i < len(args); i++ {
		if equalsIgnoreCase(args[i], "ENTRIESREAD") && i+1 < len(args) {
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			read, valid = n, true
			i++
			continue
		}
		conn.WriteError(errMsgSyntax)
		return
	}
	if g.LastDelivered == id && g.EntriesRead == read && g.EntriesReadValid == valid {
		suppressEffect(conn)
	} else if id.Less(g.LastDelivered) {
		db.signalStream(key)
	}
	g.LastDelivered, g.EntriesRead, g.EntriesReadValid = id, read, valid
	conn.WriteString("OK")
}

// resolveGroupID 解析组游标：`$` 表示流当前的末尾。
func resolveGroupID(st *Stream, arg string) (StreamID, string) {
	if arg == "$" {
		return st.LastID, ""
	}
	id, ok := parseStreamIDWithDefault(arg, 0)
	if !ok {
		return StreamID{}, errMsgStreamBadID
	}
	return id, ""
}

// cmdXReadGroup 处理
// XREADGROUP GROUP g c [COUNT n] [BLOCK ms] [NOACK] STREAMS key... id...
func (s *Server) cmdXReadGroup(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.readStreams(conn, tenant, db.index, args, true)
}

// readGroup 在租户写锁下完成一次尝试。等待时只保留组身份，醒来必须重新取游标。
func (r *streamRead) readGroup(conn redcon.Conn, db *RedisDB) ([]streamReadResult, bool) {
	keys, ids := r.keys, r.ids
	now := nowMillis()

	// 先校验全部流和历史起点。重复的键共用一份暂存游标和消费者费用。
	type target struct {
		stream *Stream
		change *streamGroupChange
	}
	targets := make([]target, len(keys))
	byKey := make(map[string]*streamGroupChange, len(keys))
	var changes []*streamGroupChange
	for i, key := range keys {
		db.expireIfNeededUnsafe(key)
		stream, g, ok := requireGroup(conn, db, key, r.group, " in XREADGROUP with GROUP option")
		if !ok {
			return nil, false
		}
		if r.block {
			if r.waiter != nil && r.groups[i] != g {
				conn.WriteError("NOGROUP the consumer group was destroyed while the client was blocked")
				return nil, false
			}
			r.groups[i] = g
		}
		u := byKey[key]
		if u == nil {
			u = newStreamGroupChange(key, g, r.consumer, now)
			byKey[key] = u
			changes = append(changes, u)
		}
		targets[i].stream, targets[i].change = stream, u
	}

	var results []streamReadResult
	for i, t := range targets {
		u := t.change
		var entries []StreamEntry
		if ids[i] == ">" {
			entries = t.stream.entriesAfter(u.last, r.count)
			if len(entries) == 0 {
				continue
			}
			u.last = entries[len(entries)-1].ID
			u.read += int64(len(entries))
			u.valid, u.active = true, now
			if !r.noAck {
				for _, e := range entries {
					u.deliver(e.ID, now, 1)
				}
			}
		} else {
			// 历史重读不动组游标，即使为空也要返回该流的空数组。
			entries = u.readHistory(t.stream, r.cursors[i], r.count)
		}
		results = append(results, streamReadResult{key: u.key, entries: entries})
	}
	if len(results) == 0 && r.block {
		// 空等和竞争失败都不产生消费、WATCH 失效或持久化效果。
		return nil, true
	}
	return results, commitStreamChanges(conn, db.tenant, db, changes...)
}

// readHistory 严格排除起点。被删记录保留 ID 和空占位，只为实际重投的消息计次。
func (u *streamGroupChange) readHistory(st *Stream, start StreamID, count int) []StreamEntry {
	var tree *btree.BTree
	if c := u.group.Consumers[u.consumer]; c != nil {
		tree = orderedPendingIDs(&c.ordered, c.Pending)
	}
	if len(u.ids) != 0 {
		// 同一条命令先对该流读了新消息，历史读取也要看见暂存的分配。
		if tree == nil {
			tree = orderedPendingIDs(&tree, u.pending)
		} else {
			tree = tree.Copy()
			for _, id := range u.ids {
				tree.Set(id)
			}
		}
	}
	if tree == nil {
		return nil
	}
	var entries []StreamEntry
	tree.Ascend(start, func(item any) bool {
		id := item.(StreamID)
		if !start.Less(id) {
			return true
		}
		p := u.lookup(id)
		if p == nil || p.Consumer != u.consumer {
			return true
		}
		entry, found := st.findEntry(id)
		if found {
			u.deliver(id, u.seen, nextDeliveryCount(p.DeliveryCount))
			u.active = u.seen
		} else {
			entry.ID = id
		}
		entries = append(entries, entry)
		return count <= 0 || len(entries) < count
	})
	return entries
}

// RETRYCOUNT 可显式设置到上界，避免下一次投递回绕为负数。
func nextDeliveryCount(count int64) int64 {
	if count == math.MaxInt64 {
		return count
	}
	return count + 1
}

// cmdXAck 处理 XACK key group id [id ...]
func (s *Server) cmdXAck(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError(errWrongArgs("XACK"))
		return
	}
	ids := make([]StreamID, 0, len(args)-2)
	for _, a := range args[2:] {
		id, ok := parseExactStreamID(a)
		if !ok {
			conn.WriteError(errMsgStreamBadID)
			return
		}
		ids = append(ids, id)
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if db.wrongTypeUnsafe(args[0], TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	acked := 0
	if stream, ok := db.streamVal(args[0]); ok {
		if g, has := stream.group(args[1]); has {
			for _, id := range ids {
				if g.removePending(id) {
					acked++
				}
			}
		}
	}
	if acked == 0 {
		suppressEffect(conn)
	}
	tenant.usedBytes -= streamPendingSize(acked)
	conn.WriteInt(acked)
}

// cmdXPending 处理
// XPending key group                                  → 汇总形式
// XPending key group [IDLE ms] start end count [consumer] → 明细形式
func (s *Server) cmdXPending(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("XPENDING"))
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	_, g, ok := requireGroup(conn, db, args[0], args[1], "")
	if !ok {
		return
	}

	if len(args) == 2 {
		writeXPendingSummary(conn, g)
		return
	}

	i := 2
	var minIdle int64
	if equalsIgnoreCase(args[i], "IDLE") && i+1 < len(args) {
		n, err := strconv.ParseInt(args[i+1], 10, 64)
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		minIdle = n
		i += 2
	}
	if i+3 > len(args) {
		conn.WriteError(errMsgSyntax)
		return
	}
	start, ok1 := parseRangeBound(args[i], true)
	end, ok2 := parseRangeBound(args[i+1], false)
	if !ok1 || !ok2 {
		conn.WriteError(errMsgStreamBadID)
		return
	}
	count, err := strconv.Atoi(args[i+2])
	if err != nil {
		conn.WriteError(errMsgNotInteger)
		return
	}
	filterConsumer := ""
	if i+3 < len(args) {
		filterConsumer = args[i+3]
	}

	now := nowMillis()
	var rows []*StreamPending
	for _, p := range g.SortedPending() {
		if p.ID.Less(start) || end.Less(p.ID) {
			continue
		}
		if filterConsumer != "" && p.Consumer != filterConsumer {
			continue
		}
		if minIdle > 0 && now-p.DeliveryTime < minIdle {
			continue
		}
		rows = append(rows, p)
		if count > 0 && len(rows) >= count {
			break
		}
	}

	conn.WriteArray(len(rows))
	for _, p := range rows {
		conn.WriteArray(4)
		conn.WriteBulkString(p.ID.String())
		conn.WriteBulkString(p.Consumer)
		conn.WriteInt64(now - p.DeliveryTime)
		conn.WriteInt64(p.DeliveryCount)
	}
}

// writeXPendingSummary 输出 [总数, 最小ID, 最大ID, [[消费者, 条数], ...]]
func writeXPendingSummary(conn redcon.Conn, g *StreamGroup) {
	pending := g.SortedPending()
	conn.WriteArray(4)
	conn.WriteInt(len(pending))
	if len(pending) == 0 {
		// 空 PEL 时 Redis 的最小/最大 ID 与消费者列表都是 nil
		conn.WriteNull()
		conn.WriteNull()
		conn.WriteNull()
		return
	}
	conn.WriteBulkString(pending[0].ID.String())
	conn.WriteBulkString(pending[len(pending)-1].ID.String())

	counts := make(map[string]int)
	for _, p := range pending {
		counts[p.Consumer]++
	}
	names := make([]string, 0, len(counts))
	for _, name := range g.SortedConsumerNames() {
		if counts[name] > 0 {
			names = append(names, name)
		}
	}
	conn.WriteArray(len(names))
	for _, name := range names {
		conn.WriteArray(2)
		conn.WriteBulkString(name)
		conn.WriteBulkString(strconv.Itoa(counts[name]))
	}
}

// cmdXClaim 处理
// XCLAIM key group consumer min-idle-time id... [IDLE ms] [TIME ms]
//
//	[RETRYCOUNT n] [FORCE] [JUSTID]
func (s *Server) cmdXClaim(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 5 {
		conn.WriteError(errWrongArgs("XCLAIM"))
		return
	}
	minIdle, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil {
		conn.WriteError("ERR Invalid min-idle-time argument for XCLAIM")
		return
	}

	var ids []StreamID
	i := 4
	for ; i < len(args); i++ {
		id, ok := parseExactStreamID(args[i])
		if !ok {
			break
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		conn.WriteError(errMsgStreamBadID)
		return
	}

	var idleMs, timeMs int64 = -1, -1
	retryCount := int64(-1)
	var lastID StreamID
	force, justID := false, false
	for ; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "IDLE") && i+1 < len(args):
			idleMs, err = strconv.ParseInt(args[i+1], 10, 64)
			timeMs = -1
			i++
		case equalsIgnoreCase(args[i], "TIME") && i+1 < len(args):
			timeMs, err = strconv.ParseInt(args[i+1], 10, 64)
			idleMs = -1
			i++
		case equalsIgnoreCase(args[i], "RETRYCOUNT") && i+1 < len(args):
			retryCount, err = strconv.ParseInt(args[i+1], 10, 64)
			i++
		case equalsIgnoreCase(args[i], "FORCE"):
			force = true
		case equalsIgnoreCase(args[i], "JUSTID"):
			justID = true
		case equalsIgnoreCase(args[i], "LASTID") && i+1 < len(args):
			id, valid := parseExactStreamID(args[i+1])
			if !valid {
				conn.WriteError(errMsgStreamBadID)
				return
			}
			lastID = id
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	stream, g, ok := requireGroup(conn, db, args[0], args[1], "")
	if !ok {
		return
	}
	now := nowMillis()
	u := newStreamGroupChange(args[0], g, args[2], now)
	if u.last.Less(lastID) {
		u.last = lastID
	}
	at := now
	switch {
	case timeMs >= 0 && timeMs <= now:
		at = timeMs
	case idleMs >= 0 && idleMs <= now:
		at = now - idleMs
	}
	var claimed []StreamEntry
	for _, id := range ids {
		p := u.lookup(id)
		if p == nil && !force {
			continue
		}
		entry, exists := stream.findEntry(id)
		if !exists {
			if p != nil {
				u.set(id, nil)
			}
			continue
		}
		// FORCE 新建的 PEL 尚无原消费者，无需比较空闲时间。
		attempts := int64(1)
		if p != nil {
			if minIdle > 0 && now-p.DeliveryTime < minIdle {
				continue
			}
			attempts = p.DeliveryCount
		}
		if retryCount >= 0 {
			attempts = retryCount
		} else if !justID {
			attempts = nextDeliveryCount(attempts)
		}
		u.deliver(id, at, attempts)
		u.active = now
		claimed = append(claimed, entry)
	}
	if commitStreamChanges(conn, tenant, db, u) {
		writeClaimedEntries(conn, claimed, justID)
	}
}

func writeClaimedEntries(conn redcon.Conn, claimed []StreamEntry, justID bool) {
	if !justID {
		writeStreamEntries(conn, claimed)
		return
	}
	conn.WriteArray(len(claimed))
	for _, e := range claimed {
		conn.WriteBulkString(e.ID.String())
	}
}

const (
	autoClaimDefaultCount = 100
	autoClaimScanFactor   = 10
)

// cmdXAutoClaim 处理
// XAUTOCLAIM key group consumer min-idle-time start [COUNT n] [JUSTID]
func (s *Server) cmdXAutoClaim(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 5 {
		conn.WriteError(errWrongArgs("XAUTOCLAIM"))
		return
	}
	minIdle, err := strconv.ParseInt(args[3], 10, 64)
	if err != nil {
		conn.WriteError("ERR Invalid min-idle-time argument for XAUTOCLAIM")
		return
	}
	start, ok := parseRangeBound(args[4], true)
	if !ok {
		conn.WriteError(errMsgStreamBadID)
		return
	}
	count, justID := autoClaimDefaultCount, false
	for i := 5; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "COUNT") && i+1 < len(args):
			n, cerr := strconv.Atoi(args[i+1])
			if cerr != nil || n <= 0 {
				conn.WriteError(errMsgNotInteger)
				return
			}
			count = n
			i++
		case equalsIgnoreCase(args[i], "JUSTID"):
			justID = true
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	stream, g, ok2 := requireGroup(conn, db, args[0], args[1], "")
	if !ok2 {
		return
	}
	now := nowMillis()
	u := newStreamGroupChange(args[0], g, args[2], now)
	var claimed []StreamEntry
	var deleted []StreamID
	cursor := StreamID{}
	scanned := 0
	// 按 COUNT 限制成功项，最多尝试十倍数量。避免直接按用户输入分配或做乘法溢出。
	orderedPendingIDs(&g.ordered, g.Pending).Ascend(start, func(item any) bool {
		id := item.(StreamID)
		if len(claimed)+len(deleted) >= count || scanned/autoClaimScanFactor >= count {
			cursor = id
			return false
		}
		scanned++
		entry, exists := stream.findEntry(id)
		if !exists {
			deleted = append(deleted, id)
			u.set(id, nil)
			return true
		}
		p := g.Pending[id]
		if minIdle > 0 && now-p.DeliveryTime < minIdle {
			return true
		}
		attempts := p.DeliveryCount
		if !justID {
			attempts = nextDeliveryCount(attempts)
		}
		u.deliver(id, now, attempts)
		u.active = now
		claimed = append(claimed, entry)
		return true
	})
	if !commitStreamChanges(conn, tenant, db, u) {
		return
	}
	conn.WriteArray(3)
	conn.WriteBulkString(cursor.String())
	writeClaimedEntries(conn, claimed, justID)
	conn.WriteArray(len(deleted))
	for _, id := range deleted {
		conn.WriteBulkString(id.String())
	}
}

// cmdXInfo 处理 XINFO STREAM|GROUPS|CONSUMERS
func (s *Server) cmdXInfo(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("XINFO"))
		return
	}
	if equalsIgnoreCase(args[0], "HELP") {
		writeSimpleHelp(conn, "XINFO", []string{
			"STREAM <key>",
			"GROUPS <key>",
			"CONSUMERS <key> <groupname>",
		})
		return
	}
	// 同 XGROUP：先认子命令与参数个数，再查 key
	if errMsg := checkXInfoArity(args[0], len(args)); errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	key := args[1]
	if db.wrongTypeUnsafe(key, TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var stream *Stream
	if !db.keyExpiredNowUnsafe(key) {
		stream, _ = db.streamVal(key)
	}
	if stream == nil {
		conn.WriteError("ERR no such key")
		return
	}

	switch {
	case equalsIgnoreCase(args[0], "STREAM"):
		writeXInfoStream(conn, stream)
	case equalsIgnoreCase(args[0], "GROUPS"):
		conn.WriteArray(len(stream.Groups))
		for _, name := range stream.SortedGroupNames() {
			writeXInfoGroup(conn, stream, stream.Groups[name])
		}
	case equalsIgnoreCase(args[0], "CONSUMERS"):
		if len(args) != 3 {
			conn.WriteError(errWrongArgs("XINFO|CONSUMERS"))
			return
		}
		g, has := stream.group(args[2])
		if !has {
			conn.WriteError("NOGROUP No such consumer group '" + args[2] + "' for key name '" + key + "'")
			return
		}
		now := nowMillis()
		names := g.SortedConsumerNames()
		conn.WriteArray(len(names))
		for _, name := range names {
			c := g.Consumers[name]
			conn.WriteArray(8)
			conn.WriteBulkString("name")
			conn.WriteBulkString(c.Name)
			conn.WriteBulkString("pending")
			conn.WriteInt(len(c.Pending))
			conn.WriteBulkString("idle")
			conn.WriteInt64(now - c.SeenTime)
			conn.WriteBulkString("inactive")
			conn.WriteInt64(now - c.ActiveTime)
		}
	default:
		conn.WriteError(errUnknownSubcommand(args[0], "XINFO"))
	}
}

func writeXInfoStream(conn redcon.Conn, st *Stream) {
	writeMapLen(conn, 10)
	conn.WriteBulkString("length")
	conn.WriteInt(len(st.Entries))
	// radix-tree-keys / nodes 描述的是 Redis 的基数树，我们的存储是一个切片，
	// 根本没有这个结构。这两个字段纯为兼容输出形状而存在，按 Redis 的规律
	// 折算：每个宏节点约 100 条记录，nodes = keys + 1（实测 1~100 条时
	// keys 恒为 1、nodes 恒为 2，空流则是 0 与 1）。不要拿它们估算内存。
	macroNodes := (len(st.Entries) + 99) / 100
	conn.WriteBulkString("radix-tree-keys")
	conn.WriteInt(macroNodes)
	conn.WriteBulkString("radix-tree-nodes")
	conn.WriteInt(macroNodes + 1)
	conn.WriteBulkString("last-generated-id")
	conn.WriteBulkString(st.LastID.String())
	conn.WriteBulkString("max-deleted-entry-id")
	conn.WriteBulkString(st.MaxDeletedID.String())
	conn.WriteBulkString("entries-added")
	conn.WriteInt64(int64(st.EntriesAdded))
	conn.WriteBulkString("recorded-first-entry-id")
	if len(st.Entries) > 0 {
		conn.WriteBulkString(st.Entries[0].ID.String())
	} else {
		conn.WriteBulkString(StreamID{}.String())
	}
	conn.WriteBulkString("groups")
	conn.WriteInt(len(st.Groups))
	conn.WriteBulkString("first-entry")
	if len(st.Entries) > 0 {
		writeOneStreamEntry(conn, st.Entries[0])
	} else {
		conn.WriteNull()
	}
	conn.WriteBulkString("last-entry")
	if len(st.Entries) > 0 {
		writeOneStreamEntry(conn, st.Entries[len(st.Entries)-1])
	} else {
		conn.WriteNull()
	}
}

func writeOneStreamEntry(conn redcon.Conn, e StreamEntry) {
	conn.WriteArray(2)
	conn.WriteBulkString(e.ID.String())
	conn.WriteArray(len(e.Fields))
	for _, f := range e.Fields {
		conn.WriteBulkString(f)
	}
}

func writeXInfoGroup(conn redcon.Conn, st *Stream, g *StreamGroup) {
	conn.WriteArray(12)
	conn.WriteBulkString("name")
	conn.WriteBulkString(g.Name)
	conn.WriteBulkString("consumers")
	conn.WriteInt(len(g.Consumers))
	conn.WriteBulkString("pending")
	conn.WriteInt(len(g.Pending))
	conn.WriteBulkString("last-delivered-id")
	conn.WriteBulkString(g.LastDelivered.String())
	conn.WriteBulkString("entries-read")
	if g.EntriesReadValid {
		conn.WriteInt64(g.EntriesRead)
	} else {
		// 刚创建、还没消费过的组，已读条数是「不可知」而不是 0
		conn.WriteNull()
	}
	conn.WriteBulkString("lag")
	// lag 是「组还没读到的记录数」，用累计写入量减去已读量
	lag := int64(st.EntriesAdded) - g.EntriesRead
	if lag < 0 {
		lag = 0
	}
	conn.WriteInt64(lag)
}

// writeSimpleHelp 输出 HELP 子命令的通用形态。
func writeSimpleHelp(conn redcon.Conn, cmd string, lines []string) {
	conn.WriteArray(len(lines) + 2)
	conn.WriteBulkString(cmd + " <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
	for _, l := range lines {
		conn.WriteBulkString(l)
	}
	conn.WriteBulkString("HELP")
}

// checkXGroupArity 校验 XGROUP 子命令名与参数个数。args 计入子命令本身。
// 返回空串表示通过。
func checkXGroupArity(sub string, n int) string {
	switch {
	case equalsIgnoreCase(sub, "CREATE"), equalsIgnoreCase(sub, "SETID"):
		// CREATE key group id [MKSTREAM] [ENTRIESREAD n]
		if n < 4 {
			return errWrongArgs("XGROUP|" + sub)
		}
	case equalsIgnoreCase(sub, "DESTROY"):
		if n != 3 {
			return errWrongArgs("XGROUP|" + sub)
		}
	case equalsIgnoreCase(sub, "CREATECONSUMER"), equalsIgnoreCase(sub, "DELCONSUMER"):
		if n != 4 {
			return errWrongArgs("XGROUP|" + sub)
		}
	default:
		return errUnknownSubcommand(sub, "XGROUP")
	}
	return ""
}

// checkXInfoArity 校验 XINFO 子命令名与参数个数。
func checkXInfoArity(sub string, n int) string {
	switch {
	case equalsIgnoreCase(sub, "STREAM"):
		// STREAM key [FULL [COUNT n]]
		if n < 2 {
			return errWrongArgs("XINFO|" + sub)
		}
	case equalsIgnoreCase(sub, "GROUPS"):
		if n != 2 {
			return errWrongArgs("XINFO|" + sub)
		}
	case equalsIgnoreCase(sub, "CONSUMERS"):
		if n != 3 {
			return errWrongArgs("XINFO|" + sub)
		}
	default:
		return errUnknownSubcommand(sub, "XINFO")
	}
	return ""
}
