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
		if e.Fields == nil {
			// 历史重读时已删除的待确认项保留 ID，字段位置为 nil。
			conn.WriteNull()
			continue
		}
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

// planStreamTrim 只计算即将被裁掉的条目。XADD 按追加后长度计算净增量，
// 在配额检查成功前不写切片。零 ID 表示单独执行 XTRIM。
func planStreamTrim(st *Stream, spec streamTrimSpec, added StreamID) (int, int64) {
	n := len(st.Entries)
	if !added.IsZero() {
		n++
	}
	cut := 0
	if spec.hasMaxLen && n > spec.maxLen {
		cut = n - spec.maxLen
	}
	if spec.hasMinID {
		cut = st.searchIndex(spec.minID)
		if !added.IsZero() && added.Less(spec.minID) {
			cut = n
		}
	}
	var freed int64
	for _, entry := range st.Entries[:min(cut, len(st.Entries))] {
		freed += streamFlatEntrySize(entry.ID, entry.Fields)
	}
	return cut, freed
}

func trimStream(st *Stream, cut int) {
	if cut == 0 {
		return
	}
	last := st.Entries[cut-1].ID
	if st.MaxDeletedID.Less(last) {
		st.MaxDeletedID = last
	}
	// 释放字段引用，窗口前移时由 append 摊销扩容，避免每追加一项复制整个窗口。
	clear(st.Entries[:cut])
	st.Entries = st.Entries[cut:]
	if cut >= len(st.Entries) {
		st.Entries = append([]StreamEntry(nil), st.Entries...)
	}
}

// cmdXAdd 处理 XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] n [LIMIT c]] <*|id> field value ...
func (s *Server) cmdXAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError(errWrongArgs("XADD"))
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
		conn.WriteError(errWrongArgs("XADD"))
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
			suppressEffect(conn)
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
	cut, freed := planStreamTrim(stream, trim, id)
	if cut > len(stream.Entries) {
		// MAXLEN 0 或 MINID 超过本次 ID，追加的条目也会被立即裁剪。
		freed += added
	}
	delta := db.newKeyBaseCharge(key) + added - freed
	if delta > 0 && !tenant.hasRoomExceptUnsafe(delta, db, key) {
		conn.WriteError(errMsgMemoryLimit)
		return
	}

	stream.Entries = append(stream.Entries, StreamEntry{ID: id, Fields: append([]string(nil), fields...)})
	stream.LastID = id
	stream.EntriesAdded++
	trimStream(stream, cut)

	if !exists {
		db.setKeyTypeUnsafe(key, TypeStream).obj = stream
	}
	tenant.usedBytes += added - freed
	if exists && len(stream.Entries) > 0 {
		// 新键的唤醒由 setKeyTypeUnsafe 统一处理。
		db.signalStream(key)
	}

	// 自动生成的 ID 取自当前时间，原样记进 AOF 的话从节点会算出另一个 ID。
	// 固化成具体 ID 再传播，主从的条目标识才一致。
	if idArg == "*" || strings.HasSuffix(idArg, "-*") {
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
	if st.LastID == maxStreamID {
		return StreamID{}, errMsgStreamIDTooSmall
	}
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
		conn.WriteError(errWrongArgs(name))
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
		conn.WriteError(errWrongArgs("XLEN"))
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
		conn.WriteError(errWrongArgs("XDEL"))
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
		suppressEffect(conn)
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
		copy(stream.Entries[i:], stream.Entries[i+1:])
		last := len(stream.Entries) - 1
		stream.Entries[last] = StreamEntry{}
		stream.Entries = stream.Entries[:last]
		if stream.MaxDeletedID.Less(id) {
			stream.MaxDeletedID = id
		}
		deleted++
	}
	// 与 Redis 一致：删空也保留这个 key，消费组还挂在它上面
	if deleted == 0 {
		suppressEffect(conn)
	}
	tenant.usedBytes -= freed
	conn.WriteInt(deleted)
}

// cmdXTrim 处理 XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT n]
func (s *Server) cmdXTrim(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError(errWrongArgs("XTRIM"))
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
		suppressEffect(conn)
		conn.WriteInt(0)
		return
	}
	removed, freed := planStreamTrim(stream, spec, StreamID{})
	trimStream(stream, removed)
	if removed == 0 {
		suppressEffect(conn)
	}
	tenant.usedBytes -= freed
	conn.WriteInt(removed)
}

// cmdXSetID 处理 XSETID key id [ENTRIESADDED n] [MAXDELETEDID id]
func (s *Server) cmdXSetID(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 2 {
		conn.WriteError(errWrongArgs("XSETID"))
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
func (s *Server) cmdXRead(conn redcon.Conn, db *RedisDB, args []string) {
	s.readStreams(conn, db.tenant, db.index, args, false)
}

// 首次扫描在同一把锁下为所有 $ 取锚点。空流的锚点是 0-0，后续唤醒不刷新。
func (r *streamRead) readPlain(conn redcon.Conn, db *RedisDB) ([]streamReadResult, bool) {
	var results []streamReadResult
	for i, key := range r.keys {
		if db.keyExpiredNowUnsafe(key) {
			continue
		}
		if db.wrongTypeUnsafe(key, TypeStream) {
			conn.WriteError(ErrMsgWrongType)
			return nil, false
		}
		stream, ok := db.streamVal(key)
		if !ok {
			continue
		}
		if r.waiter == nil && r.ids[i] == "$" {
			r.cursors[i] = stream.LastID
			continue
		}
		if entries := stream.entriesAfter(r.cursors[i], r.count); len(entries) > 0 {
			results = append(results, streamReadResult{key, entries})
		}
	}
	return results, true
}
