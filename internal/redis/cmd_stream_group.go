package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// Stream 消费组：XGROUP / XREADGROUP / XACK / XPENDING / XCLAIM /
// XAUTOCLAIM / XINFO。
//
// 复制上这几条都是写命令（它们都会改组游标或 PEL），按原样传播即可保证收敛：
// 从节点上组游标与 PEL 的初始状态与主节点相同，同一条命令作用其上必然得到
// 同样的结果。唯一不完全一致的是 PEL 里记录的投递时刻——它取自各自的本地
// 时钟，会差一个复制延迟。这只影响故障切换后 XPENDING 显示的 idle 值，
// 不影响哪些记录处于待确认状态。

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
			conn.WriteInt(0)
			return
		}
		if _, has := stream.group(group); !has {
			conn.WriteInt(0)
			return
		}
		delete(stream.Groups, group)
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
		_, created := g.consumer(args[3], nowMillis(), true)
		if created {
			conn.WriteInt(1)
			return
		}
		conn.WriteInt(0)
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
			conn.WriteInt(0)
			return
		}
		// 返回被删掉的消费者名下还有多少条待确认——这些记录会从 PEL 里一并消失，
		// 调用方据此判断有没有丢消息
		pending := len(c.Pending)
		for id := range c.Pending {
			delete(g.Pending, id)
		}
		delete(g.Consumers, args[3])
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
		if !tenant.hasRoomUnsafe(db.newKeyBaseCharge(key)) {
			conn.WriteError(errMsgMemoryLimit)
			return
		}
		db.setKeyTypeUnsafe(key, TypeStream).obj = stream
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
	g.LastDelivered = id
	for i := 4; i < len(args); i++ {
		if equalsIgnoreCase(args[i], "ENTRIESREAD") && i+1 < len(args) {
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			g.EntriesRead, g.EntriesReadValid = n, true
			i++
			continue
		}
		conn.WriteError(errMsgSyntax)
		return
	}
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
	if len(args) < 6 || !equalsIgnoreCase(args[0], "GROUP") {
		conn.WriteError("ERR Missing GROUP keyword or consumer/group name in XREADGROUP")
		return
	}
	group, consumer := args[1], args[2]

	count, noAck, streamsIdx := 0, false, -1
	for i := 3; i < len(args) && streamsIdx < 0; i++ {
		switch {
		case equalsIgnoreCase(args[i], "COUNT") && i+1 < len(args):
			n, err := strconv.Atoi(args[i+1])
			if err != nil {
				conn.WriteError(errMsgNotInteger)
				return
			}
			count = n
			i++
		case equalsIgnoreCase(args[i], "BLOCK") && i+1 < len(args):
			// 与 XREAD 一致：接受但不阻塞，见 README
			if _, err := strconv.Atoi(args[i+1]); err != nil {
				conn.WriteError("ERR timeout is not an integer or out of range")
				return
			}
			i++
		case equalsIgnoreCase(args[i], "NOACK"):
			noAck = true
		case equalsIgnoreCase(args[i], "STREAMS"):
			streamsIdx = i
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}
	if streamsIdx < 0 {
		conn.WriteError(errMsgSyntax)
		return
	}
	rest := args[streamsIdx+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		conn.WriteError("ERR Unbalanced XREADGROUP list of streams: for each stream key an ID or '>' must be specified.")
		return
	}
	keys, ids := rest[:len(rest)/2], rest[len(rest)/2:]

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	now := nowMillis()

	type result struct {
		key     string
		entries []StreamEntry
	}
	var results []result
	for i, key := range keys {
		db.expireIfNeededUnsafe(key)
		stream, g, ok := requireGroup(conn, db, key, group, " in XREADGROUP with GROUP option")
		if !ok {
			return
		}
		c, _ := g.consumer(consumer, now, true)

		if ids[i] == ">" {
			// 取组游标之后的新记录，并挂进 PEL
			entries := stream.Range(g.LastDelivered.Next(), maxStreamID, count)
			for _, e := range entries {
				g.LastDelivered = e.ID
				g.EntriesRead++
				g.EntriesReadValid = true
				if !noAck {
					g.addPending(e.ID, c, now)
				}
			}
			if len(entries) > 0 {
				c.ActiveTime = now
			}
			// 与 Redis 一致：`>` 没有新记录时该流整体不出现在结果里
			if len(entries) > 0 {
				results = append(results, result{key: key, entries: entries})
			}
			continue
		}

		// 给具体 ID 时是「重读该消费者自己待确认的历史记录」，不动组游标
		start, valid := parseStreamIDWithDefault(ids[i], 0)
		if !valid {
			conn.WriteError(errMsgStreamBadID)
			return
		}
		entries := make([]StreamEntry, 0, 8)
		for _, p := range g.SortedPending() {
			if p.Consumer != consumer || !start.Less(p.ID) && p.ID.Compare(start) != 0 {
				continue
			}
			if p.ID.Less(start) {
				continue
			}
			e, found := stream.findEntry(p.ID)
			if !found {
				// 记录已被 XDEL 删除，Redis 在这里返回一个 nil 占位
				entries = append(entries, StreamEntry{ID: p.ID, Fields: nil})
			} else {
				entries = append(entries, e)
			}
			if count > 0 && len(entries) >= count {
				break
			}
		}
		// 历史重读即使为空也要返回该流的空数组，调用方据此知道「没有积压了」
		results = append(results, result{key: key, entries: entries})
	}

	if len(results) == 0 {
		conn.WriteNull()
		return
	}
	conn.WriteArray(len(results))
	for _, r := range results {
		conn.WriteArray(2)
		conn.WriteBulkString(r.key)
		conn.WriteArray(len(r.entries))
		for _, e := range r.entries {
			conn.WriteArray(2)
			conn.WriteBulkString(e.ID.String())
			if e.Fields == nil {
				// 已被删除的待确认记录：字段位置是 nil，不是空数组
				conn.WriteNull()
				continue
			}
			conn.WriteArray(len(e.Fields))
			for _, f := range e.Fields {
				conn.WriteBulkString(f)
			}
		}
	}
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
	stream, ok := db.streamVal(args[0])
	if !ok {
		conn.WriteInt(0)
		return
	}
	g, has := stream.group(args[1])
	if !has {
		conn.WriteInt(0)
		return
	}
	acked := 0
	for _, id := range ids {
		if g.removePending(id) {
			acked++
		}
	}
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
	force, justID := false, false
	for ; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "IDLE") && i+1 < len(args):
			idleMs, _ = strconv.ParseInt(args[i+1], 10, 64)
			i++
		case equalsIgnoreCase(args[i], "TIME") && i+1 < len(args):
			timeMs, _ = strconv.ParseInt(args[i+1], 10, 64)
			i++
		case equalsIgnoreCase(args[i], "RETRYCOUNT") && i+1 < len(args):
			retryCount, _ = strconv.ParseInt(args[i+1], 10, 64)
			i++
		case equalsIgnoreCase(args[i], "FORCE"):
			force = true
		case equalsIgnoreCase(args[i], "JUSTID"):
			justID = true
		case equalsIgnoreCase(args[i], "LASTID") && i+1 < len(args):
			i++ // 仅供主从传播使用，这里接受但不需要处理
		default:
			conn.WriteError(errMsgSyntax)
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
	c, _ := g.consumer(args[2], now, true)

	claimed := make([]StreamEntry, 0, len(ids))
	claimedIDs := make([]StreamID, 0, len(ids))
	for _, id := range ids {
		p, inPEL := g.Pending[id]
		entry, exists := stream.findEntry(id)

		if !inPEL {
			// FORCE 允许给还没进 PEL 的记录建条目，前提是记录本身存在
			if !force || !exists {
				continue
			}
			g.addPending(id, c, now)
			p = g.Pending[id]
		}
		if now-p.DeliveryTime < minIdle {
			continue
		}
		if !exists {
			// 记录已被删除：Redis 会顺手把这条 PEL 清掉，避免永远认领不到
			g.removePending(id)
			continue
		}

		// 转移归属
		if old, has := g.Consumers[p.Consumer]; has {
			delete(old.Pending, id)
		}
		p.Consumer = c.Name
		c.Pending[id] = struct{}{}

		switch {
		case timeMs >= 0:
			p.DeliveryTime = timeMs
		case idleMs >= 0:
			p.DeliveryTime = now - idleMs
		default:
			p.DeliveryTime = now
		}
		if retryCount >= 0 {
			p.DeliveryCount = retryCount
		} else if !justID {
			// JUSTID 不算一次新投递，这是 Redis 明确的语义
			p.DeliveryCount++
		}

		claimed = append(claimed, entry)
		claimedIDs = append(claimedIDs, id)
	}
	c.ActiveTime = now

	if justID {
		conn.WriteArray(len(claimedIDs))
		for _, id := range claimedIDs {
			conn.WriteBulkString(id.String())
		}
		return
	}
	writeStreamEntries(conn, claimed)
}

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
	count, justID := 100, false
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
	c, _ := g.consumer(args[2], now, true)

	claimed := make([]StreamEntry, 0, count)
	var deleted []StreamID
	cursor := StreamID{}
	scanned := 0
	pending := g.SortedPending()
	for idx, p := range pending {
		if p.ID.Less(start) {
			continue
		}
		if scanned >= count {
			// 游标停在下一条未处理的位置，调用方据此继续
			cursor = pending[idx].ID
			break
		}
		scanned++
		if now-p.DeliveryTime < minIdle {
			continue
		}
		entry, exists := stream.findEntry(p.ID)
		if !exists {
			// 记录已被 XDEL 删除：清掉 PEL 并计入第三个返回值
			deleted = append(deleted, p.ID)
			g.removePending(p.ID)
			continue
		}
		if old, has := g.Consumers[p.Consumer]; has {
			delete(old.Pending, p.ID)
		}
		p.Consumer = c.Name
		c.Pending[p.ID] = struct{}{}
		p.DeliveryTime = now
		if !justID {
			p.DeliveryCount++
		}
		claimed = append(claimed, entry)
	}
	c.ActiveTime = now

	conn.WriteArray(3)
	conn.WriteBulkString(cursor.String())
	if justID {
		conn.WriteArray(len(claimed))
		for _, e := range claimed {
			conn.WriteBulkString(e.ID.String())
		}
	} else {
		writeStreamEntries(conn, claimed)
	}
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
