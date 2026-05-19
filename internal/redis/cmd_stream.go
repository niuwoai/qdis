package redis

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
)

// streamIDLess 比较 stream ID: timestamp-sequence，返回 a < b
func streamIDLess(a, b string) bool {
	ap, as := parseStreamID(a)
	bp, bs := parseStreamID(b)
	if ap != bp {
		return ap < bp
	}
	return as < bs
}

// streamIDLessOrEqual 返回 a <= b
func streamIDLessOrEqual(a, b string) bool {
	return a == b || streamIDLess(a, b)
}

// parseStreamID 解析 "timestamp-sequence" 格式，返回 (timestamp, sequence)
func parseStreamID(id string) (int64, int64) {
	parts := strings.SplitN(id, "-", 2)
	if len(parts) != 2 {
		return 0, 0
	}
	ts, _ := strconv.ParseInt(parts[0], 10, 64)
	seq, _ := strconv.ParseInt(parts[1], 10, 64)
	return ts, seq
}

// generateStreamID 生成新 ID：timestamp-sequence
func generateStreamID(stream *Stream) string {
	now := time.Now().UnixMilli()
	seq := int64(0)
	if len(stream.Entries) > 0 {
		last := stream.Entries[len(stream.Entries)-1]
		lastTs, lastSeq := parseStreamID(last.ID)
		if lastTs == now {
			seq = lastSeq + 1
		}
	}
	return fmt.Sprintf("%d-%d", now, seq)
}

// cmdXAdd 处理 XADD 命令
// XADD key [MAXLEN ~ N] * field value [field value ...]
func (s *Server) cmdXAdd(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 4 {
		conn.WriteError("ERR wrong number of arguments for 'XADD' command")
		return
	}

	key := args[0]
	args = args[1:]

	// 解析 MAXLEN ~ N（可选）
	maxLen := 0
	for len(args) >= 3 && strings.ToUpper(args[0]) == "MAXLEN" && args[1] == "~" {
		n, err := strconv.Atoi(args[2])
		if err != nil || n < 0 {
			conn.WriteError("ERR invalid MAXLEN argument")
			return
		}
		maxLen = n
		args = args[3:]
	}

	if len(args) < 2 || args[0] != "*" {
		conn.WriteError("ERR wrong number of arguments for 'XADD' command")
		return
	}

	// field value 对
	if len(args[1:])%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'XADD' command")
		return
	}

	fields := make(map[string]string)
	for i := 1; i < len(args); i += 2 {
		fields[args[i]] = args[i+1]
	}

	tenant.mu.Lock()
	defer tenant.mu.Unlock()

	if typ, exists := db.keys[key]; exists && typ != "stream" {
		conn.WriteError("ERR wrong type")
		return
	}

	stream, exists := db.streamKeys[key]
	if !exists {
		stream = &Stream{Entries: make([]StreamEntry, 0)}
	}

	// 估算内存增量
	var delta int64
	for k, v := range fields {
		delta += int64(len(k) + len(v))
	}
	delta += 32 // ID 开销

	if tenant.usedBytes+delta > tenant.memoryLimit {
		conn.WriteError("ERR memory limit exceeded")
		return
	}

	id := generateStreamID(stream)
	entry := StreamEntry{ID: id, Fields: fields}
	stream.Entries = append(stream.Entries, entry)

	// MAXLEN 裁剪（从头部删除）
	if maxLen > 0 && len(stream.Entries) > maxLen {
		toRemove := len(stream.Entries) - maxLen
		var freed int64
		for i := 0; i < toRemove; i++ {
			e := stream.Entries[i]
			freed += int64(len(e.ID))
			for k, v := range e.Fields {
				freed += int64(len(k) + len(v))
			}
		}
		stream.Entries = stream.Entries[toRemove:]
		delta -= freed
	}

	if !exists {
		db.streamKeys[key] = stream
		db.keys[key] = "stream"
	}
	tenant.usedBytes += delta
	conn.WriteBulkString(id)
}

// cmdXRange 处理 XRANGE 命令
// XRANGE key start end [COUNT count]
func (s *Server) cmdXRange(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'XRANGE' command")
		return
	}

	key := args[0]
	start := args[1]
	end := args[2]
	count := 0
	if len(args) >= 5 && strings.ToUpper(args[3]) == "COUNT" {
		count, _ = strconv.Atoi(args[4])
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	stream, ok := db.streamKeys[key]
	if !ok {
		conn.WriteArray(0)
		return
	}

	if typ, exists := db.keys[key]; exists && typ != "stream" {
		conn.WriteError("ERR wrong type")
		return
	}

	// 解析 start/end：- 或 + 表示最小/最大
	var startTs, startSeq int64 = 0, 0
	if start != "-" {
		startTs, startSeq = parseStreamID(start)
	}

	var endTs, endSeq int64 = 1<<63 - 1, 1<<63 - 1
	if end != "+" {
		endTs, endSeq = parseStreamID(end)
	}

	var result [][]interface{}
	for _, e := range stream.Entries {
		ets, eseq := parseStreamID(e.ID)
		if ets < startTs || (ets == startTs && eseq < startSeq) {
			continue
		}
		if ets > endTs || (ets == endTs && eseq > endSeq) {
			break
		}
		// 构建 [id, [field, value, ...]]
		row := []interface{}{e.ID, e.Fields}
		result = append(result, row)
		if count > 0 && len(result) >= count {
			break
		}
	}

	conn.WriteArray(len(result))
	for _, row := range result {
		id := row[0].(string)
		fields := row[1].(map[string]string)
		conn.WriteArray(2)
		conn.WriteBulkString(id)
		conn.WriteArray(len(fields) * 2)
		for k, v := range fields {
			conn.WriteBulkString(k)
			conn.WriteBulkString(v)
		}
	}
}

// cmdXLen 处理 XLEN 命令
func (s *Server) cmdXLen(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 1 {
		conn.WriteError("ERR wrong number of arguments for 'XLEN' command")
		return
	}

	key := args[0]
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	stream, ok := db.streamKeys[key]
	if !ok {
		conn.WriteInt(0)
		return
	}

	if typ, exists := db.keys[key]; exists && typ != "stream" {
		conn.WriteError("ERR wrong type")
		return
	}

	conn.WriteInt(len(stream.Entries))
}

// cmdXRead 处理 XREAD 命令
// XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
func (s *Server) cmdXRead(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'XREAD' command")
		return
	}

	count := 0
	blockMs := 0
	i := 0
	for i < len(args) {
		arg := strings.ToUpper(args[i])
		if arg == "COUNT" && i+1 < len(args) {
			count, _ = strconv.Atoi(args[i+1])
			i += 2
			continue
		}
		if arg == "BLOCK" && i+1 < len(args) {
			blockMs, _ = strconv.Atoi(args[i+1])
			i += 2
			continue
		}
		if arg == "STREAMS" && i+1 < len(args) {
			i++
			break
		}
		i++
	}

	remaining := args[i:]
	if len(remaining)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'XREAD' command")
		return
	}
	n := len(remaining) / 2
	keys := remaining[:n]
	ids := remaining[n:]

	// BLOCK 暂不支持，返回 nil
	if blockMs > 0 {
		conn.WriteNull()
		return
	}

	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()

	// 构建响应：[[key, [[id, [f,v,f,v,...]], ...]], ...]
	var result [][]interface{}
	for ki, key := range keys {
		startID := ids[ki]
		stream, ok := db.streamKeys[key]
		if !ok {
			continue
		}
		if typ, exists := db.keys[key]; exists && typ != "stream" {
			continue
		}

		var entries [][]interface{}
		for _, e := range stream.Entries {
			if startID == "$" {
				// $ 表示只读新消息，非阻塞时返回空
				break
			}
			if streamIDLessOrEqual(e.ID, startID) {
				continue
			}
			row := []interface{}{e.ID, e.Fields}
			entries = append(entries, row)
			if count > 0 && len(entries) >= count {
				break
			}
		}
		if len(entries) > 0 {
			result = append(result, []interface{}{key, entries})
		}
	}

	if len(result) == 0 {
		conn.WriteNull()
		return
	}

	conn.WriteArray(len(result))
	for _, item := range result {
		key := item[0].(string)
		entries := item[1].([][]interface{})
		conn.WriteArray(2)
		conn.WriteBulkString(key)
		conn.WriteArray(len(entries))
		for _, row := range entries {
			id := row[0].(string)
			fields := row[1].(map[string]string)
			conn.WriteArray(2)
			conn.WriteBulkString(id)
			conn.WriteArray(len(fields) * 2)
			for k, v := range fields {
				conn.WriteBulkString(k)
				conn.WriteBulkString(v)
			}
		}
	}
}
