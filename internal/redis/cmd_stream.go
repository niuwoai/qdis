package redis

import (
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// Stream 的基础命令：XADD / XLEN / XRANGE / XREVRANGE / XREAD / XDEL /
// XTRIM / XSETID。消费组相关的在 cmd_stream_group.go。

const (
	errMsgStreamBadID      = "ERR Invalid stream ID specified as stream command argument"
	errMsgStreamIDTooSmall = "ERR The ID specified in XADD is equal or smaller than the target stream top item"
)

func nowMillis() int64 { return time.Now().UnixMilli() }

// writeStreamEntries 输出 [[id, [f, v, ...]], ...]。
func writeStreamEntries(conn redcon.Conn, entries []StreamEntry) {
	conn.WriteArray(len(entries))
	for _, e := range entries {
		conn.WriteArray(2)
		conn.WriteBulkString(e.ID.String())
		conn.WriteArray(len(e.Fields))
		for _, f := range e.Fields {
			conn.WriteBulkString(f)
		}
	}
}

// streamTrimSpec 是 MAXLEN / MINID 的裁剪参数。
type streamTrimSpec struct {
	hasMaxLen bool
	maxLen    int
	hasMinID  bool
	minID     StreamID
	// approx 对应 `~`。我们的实现始终精确裁剪，近似标记只为接受语法：
	// 底层是切片，裁掉头部本就是一次切片操作，没有必要留「近似」的余地。
	approx bool
	limit  int
}

// parseTrimSpec 解析 [MAXLEN|MINID [=|~] threshold [LIMIT n]]，返回消费掉的参数个数。
func parseTrimSpec(args []string, i int) (streamTrimSpec, int, string) {
	var spec streamTrimSpec
	isMaxLen := equalsIgnoreCase(args[i], "MAXLEN")
	start := i
	i++
	if i < len(args) && (args[i] == "~" || args[i] == "=") {
		spec.approx = args[i] == "~"
		i++
	}
	if i >= len(args) {
		return spec, 0, errMsgSyntax
	}
	if isMaxLen {
		n, err := strconv.Atoi(args[i])
		if err != nil || n < 0 {
			return spec, 0, errMsgNotInteger
		}
		spec.hasMaxLen, spec.maxLen = true, n
	} else {
		id, ok := parseStreamIDWithDefault(args[i], 0)
		if !ok {
			return spec, 0, errMsgStreamBadID
		}
		spec.hasMinID, spec.minID = true, id
	}
	i++
	if i+1 < len(args) && equalsIgnoreCase(args[i], "LIMIT") {
		n, err := strconv.Atoi(args[i+1])
		if err != nil {
			return spec, 0, errMsgNotInteger
		}
		// LIMIT 只对近似裁剪有意义；我们精确裁剪，接受但不使用
		spec.limit = n
		i += 2
	}
	return spec, i - start, ""
}

// trimStream 按裁剪参数删除头部条目，返回删除条数与释放的字节数。
//
// 返回字节数而不是让调用方前后各算一次 streamTotalSize：那样每次 XADD 都要
// 扫一遍整条流，建一条 N 条记录的流就是 O(N²)。
func trimStream(st *Stream, spec streamTrimSpec) (int, int64) {
	cut := 0
	if spec.hasMaxLen && len(st.Entries) > spec.maxLen {
		cut = len(st.Entries) - spec.maxLen
	}
	if spec.hasMinID {
		if i := st.searchIndex(spec.minID); i > cut {
			cut = i
		}
	}
	if cut <= 0 {
		return 0, 0
	}
	var freed int64
	for i := 0; i < cut; i++ {
		freed += streamFlatEntrySize(st.Entries[i].ID, st.Entries[i].Fields)
	}
	// 记住被删掉的最大 ID：XSETID 的校验与 XINFO 的 max-deleted-entry-id 要用
	last := st.Entries[cut-1].ID
	if st.MaxDeletedID.Less(last) {
		st.MaxDeletedID = last
	}
	st.Entries = append([]StreamEntry(nil), st.Entries[cut:]...)
	return cut, freed
}

// cmdXAdd 处理 XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] n [LIMIT c]] <*|id> field value ...
func (s *Server) cmdXAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError("ERR wrong number of arguments for 'XADD' command")
		return
	}
	key := args[0]

	i := 1
	noMkStream := false
	var trim streamTrimSpec
optLoop:
	for i < len(args) {
		switch {
		case equalsIgnoreCase(args[i], "NOMKSTREAM"):
			noMkStream = true
			i++
		case equalsIgnoreCase(args[i], "MAXLEN"), equalsIgnoreCase(args[i], "MINID"):
			spec, used, errMsg := parseTrimSpec(args, i)
			if errMsg != "" {
				conn.WriteError(errMsg)
				return
			}
			trim, i = spec, i+used
		default:
			break optLoop
		}
	}
	if i >= len(args) {
		conn.WriteError(errMsgSyntax)
		return
	}
	idArg := args[i]
	optEnd := i
	fields := args[i+1:]
	if len(fields) == 0 || len(fields)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'XADD' command")
		return
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(key)
	if db.wrongTypeUnsafe(key, TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}

	stream, exists := db.streamVal(key)
	if !exists {
		if noMkStream {
			conn.WriteNull()
			return
		}
		stream = &Stream{}
	}

	id, errMsg := resolveXAddID(stream, idArg)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}

	added := streamFlatEntrySize(id, fields)
	if !tenant.hasRoomUnsafe(db.newKeyBaseCharge(key) + added) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	stream.Entries = append(stream.Entries, StreamEntry{ID: id, Fields: append([]string(nil), fields...)})
	stream.LastID = id
	stream.EntriesAdded++
	_, freed := trimStream(stream, trim)

	if !exists {
		db.setKeyTypeUnsafe(key, TypeStream).obj = stream
	}
	tenant.usedBytes += added - freed

	// 自动生成的 ID 取自当前时间，原样记进 AOF 的话从节点会算出另一个 ID。
	// 固化成具体 ID 再传播，主从的条目标识才一致。
	if idArg == "*" {
		eff := append([]string{key}, args[1:optEnd]...)
		eff = append(eff, id.String())
		eff = append(eff, fields...)
		recordEffect(conn, "XADD", eff)
	}

	conn.WriteBulkString(id.String())
}

// resolveXAddID 解析 XADD 的 ID 参数：`*` 自动生成，`ms-*` 自动补序号，
// 其余必须严格大于流的当前最大 ID。
func resolveXAddID(st *Stream, arg string) (StreamID, string) {
	if arg == "*" {
		return st.nextAutoID(uint64(nowMillis())), ""
	}
	if msPart, seqPart, ok := strings.Cut(arg, "-"); ok && seqPart == "*" {
		ms, err := strconv.ParseUint(msPart, 10, 64)
		if err != nil {
			return StreamID{}, errMsgStreamBadID
		}
		if ms < st.LastID.Ms {
			return StreamID{}, errMsgStreamIDTooSmall
		}
		if ms == st.LastID.Ms {
			return st.LastID.Next(), ""
		}
		return StreamID{Ms: ms, Seq: 0}, ""
	}

	id, ok := parseStreamIDWithDefault(arg, 0)
	if !ok {
		return StreamID{}, errMsgStreamBadID
	}
	if id.IsZero() {
		return StreamID{}, "ERR The ID specified in XADD must be greater than 0-0"
	}
	if !st.LastID.Less(id) {
		return StreamID{}, errMsgStreamIDTooSmall
	}
	return id, ""
}

// parseRangeBound 解析 XRANGE 的端点，支持 `-` `+` 与 `(` 开区间。
func parseRangeBound(arg string, isStart bool) (StreamID, bool) {
	exclusive := false
	if strings.HasPrefix(arg, "(") {
		exclusive, arg = true, arg[1:]
	}
	switch arg {
	case "-":
		if exclusive {
			return StreamID{}.Next(), true
		}
		return StreamID{}, true
	case "+":
		if exclusive {
			return maxStreamID.Prev(), true
		}
		return maxStreamID, true
	}
	// 起点省略序号补 0，终点补最大值——这样 "5" 才表示整个第 5 毫秒
	defaultSeq := uint64(0)
	if !isStart {
		defaultSeq = ^uint64(0)
	}
	id, ok := parseStreamIDWithDefault(arg, defaultSeq)
	if !ok {
		return StreamID{}, false
	}
	if exclusive {
		if isStart {
			return id.Next(), true
		}
		return id.Prev(), true
	}
	return id, true
}

// cmdXRange 处理 XRANGE key start end [COUNT n]；reverse 为真时是 XREVRANGE。
func (s *Server) cmdXRange(conn redcon.Conn, db *RedisDB, args []string, reverse bool) {
	name := "XRANGE"
	if reverse {
		name = "XREVRANGE"
	}
	if len(args) != 3 && len(args) != 5 {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return
	}
	// XREVRANGE 的参数顺序是 end start，与 XRANGE 相反
	startArg, endArg := args[1], args[2]
	if reverse {
		startArg, endArg = args[2], args[1]
	}
	start, ok1 := parseRangeBound(startArg, true)
	end, ok2 := parseRangeBound(endArg, false)
	if !ok1 || !ok2 {
		conn.WriteError(errMsgStreamBadID)
		return
	}
	count := 0
	if len(args) == 5 {
		if !equalsIgnoreCase(args[3], "COUNT") {
			conn.WriteError(errMsgSyntax)
			return
		}
		n, err := strconv.Atoi(args[4])
		if err != nil {
			conn.WriteError(errMsgNotInteger)
			return
		}
		count = n
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var stream *Stream
	if !db.keyExpiredNowUnsafe(args[0]) {
		stream, _ = db.streamVal(args[0])
	}
	if stream == nil {
		conn.WriteArray(0)
		return
	}
	if reverse {
		writeStreamEntries(conn, stream.RevRange(start, end, count))
		return
	}
	writeStreamEntries(conn, stream.Range(start, end, count))
}

// cmdXLen 处理 XLEN
func (s *Server) cmdXLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'XLEN' command")
		return
	}
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if db.wrongTypeUnsafe(args[0], TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	if db.keyExpiredNowUnsafe(args[0]) {
		conn.WriteInt(0)
		return
	}
	stream, ok := db.streamVal(args[0])
	if !ok {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(len(stream.Entries))
}

// cmdXDel 处理 XDEL key id [id ...]
func (s *Server) cmdXDel(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'XDEL' command")
		return
	}
	ids := make([]StreamID, 0, len(args)-1)
	for _, a := range args[1:] {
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

	deleted := 0
	var freed int64
	for _, id := range ids {
		i := stream.searchIndex(id)
		if i >= len(stream.Entries) || stream.Entries[i].ID.Compare(id) != 0 {
			continue
		}
		freed += streamFlatEntrySize(stream.Entries[i].ID, stream.Entries[i].Fields)
		stream.Entries = append(stream.Entries[:i], stream.Entries[i+1:]...)
		if stream.MaxDeletedID.Less(id) {
			stream.MaxDeletedID = id
		}
		deleted++
	}
	// 与 Redis 一致：删空也保留这个 key，消费组还挂在它上面
	tenant.usedBytes -= freed
	conn.WriteInt(deleted)
}

// cmdXTrim 处理 XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT n]
func (s *Server) cmdXTrim(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'XTRIM' command")
		return
	}
	if !equalsIgnoreCase(args[1], "MAXLEN") && !equalsIgnoreCase(args[1], "MINID") {
		conn.WriteError(errMsgSyntax)
		return
	}
	spec, used, errMsg := parseTrimSpec(args, 1)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if 1+used != len(args) {
		conn.WriteError(errMsgSyntax)
		return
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
	removed, freed := trimStream(stream, spec)
	tenant.usedBytes -= freed
	conn.WriteInt(removed)
}

// cmdXSetID 处理 XSETID key id [ENTRIESADDED n] [MAXDELETEDID id]
func (s *Server) cmdXSetID(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'XSETID' command")
		return
	}
	id, ok := parseExactStreamID(args[1])
	if !ok {
		conn.WriteError(errMsgStreamBadID)
		return
	}
	var entriesAdded int64 = -1
	var maxDeleted StreamID
	hasMaxDeleted := false
	for i := 2; i < len(args); i++ {
		switch {
		case equalsIgnoreCase(args[i], "ENTRIESADDED") && i+1 < len(args):
			n, err := strconv.ParseInt(args[i+1], 10, 64)
			if err != nil || n < 0 {
				conn.WriteError(errMsgNotInteger)
				return
			}
			entriesAdded = n
			i++
		case equalsIgnoreCase(args[i], "MAXDELETEDID") && i+1 < len(args):
			v, valid := parseExactStreamID(args[i+1])
			if !valid {
				conn.WriteError(errMsgStreamBadID)
				return
			}
			maxDeleted, hasMaxDeleted = v, true
			i++
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db.expireIfNeededUnsafe(args[0])
	if db.wrongTypeUnsafe(args[0], TypeStream) {
		conn.WriteError(ErrMsgWrongType)
		return
	}
	stream, exists := db.streamVal(args[0])
	if !exists {
		conn.WriteError("ERR no such key")
		return
	}
	// 新的 LastID 既不能小于现存的最大条目，也不能小于已删除过的最大 ID——
	// 两者任一被突破，后续 XADD 都可能生成出与历史重复的 ID。
	// 检查顺序与 Redis 一致（先 max_deleted 后 top item），两条报错文案不同，
	// 顺序反了会在同时越界时给出另一句提示。
	if id.Less(stream.MaxDeletedID) {
		conn.WriteError("ERR The ID specified in XSETID is smaller than current max_deleted_entry_id")
		return
	}
	if len(stream.Entries) > 0 && id.Less(stream.Entries[len(stream.Entries)-1].ID) {
		conn.WriteError("ERR The ID specified in XSETID is smaller than the target stream top item")
		return
	}
	stream.LastID = id
	if entriesAdded >= 0 {
		stream.EntriesAdded = uint64(entriesAdded)
	}
	if hasMaxDeleted {
		stream.MaxDeletedID = maxDeleted
	}
	conn.WriteString("OK")
}

// cmdXRead 处理 XREAD [COUNT n] [BLOCK ms] STREAMS key... id...
//
// BLOCK 被接受但按非阻塞处理，且这一点写在了 README 里。真正的阻塞式 XREAD
// 需要接进 blockingRegistry 与 BLPOP 共用等待机制；在此之前明确说明，
// 好过静默忽略超时参数让调用方以为自己在等待、实际在空转轮询。
func (s *Server) cmdXRead(conn redcon.Conn, db *RedisDB, args []string) {
	count, streamsIdx := 0, -1
	for i := 0; i < len(args) && streamsIdx < 0; i++ {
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
			if _, err := strconv.Atoi(args[i+1]); err != nil {
				conn.WriteError("ERR timeout is not an integer or out of range")
				return
			}
			i++
		case equalsIgnoreCase(args[i], "STREAMS"):
			streamsIdx = i
		}
	}
	if streamsIdx < 0 {
		conn.WriteError(errMsgSyntax)
		return
	}
	rest := args[streamsIdx+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		conn.WriteError("ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.")
		return
	}
	keys, ids := rest[:len(rest)/2], rest[len(rest)/2:]

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	type result struct {
		key     string
		entries []StreamEntry
	}
	var results []result
	for i, key := range keys {
		if db.wrongTypeUnsafe(key, TypeStream) {
			conn.WriteError(ErrMsgWrongType)
			return
		}
		var stream *Stream
		if !db.keyExpiredNowUnsafe(key) {
			stream, _ = db.streamVal(key)
		}
		if stream == nil {
			continue
		}
		if ids[i] == "$" {
			// $ 表示「只要此刻之后的新消息」，非阻塞下必然为空
			continue
		}
		after, ok := parseStreamIDWithDefault(ids[i], 0)
		if !ok {
			conn.WriteError(errMsgStreamBadID)
			return
		}
		entries := stream.Range(after.Next(), maxStreamID, count)
		if len(entries) > 0 {
			results = append(results, result{key: key, entries: entries})
		}
	}

	if len(results) == 0 {
		conn.WriteNull()
		return
	}
	conn.WriteArray(len(results))
	for _, r := range results {
		conn.WriteArray(2)
		conn.WriteBulkString(r.key)
		writeStreamEntries(conn, r.entries)
	}
}
