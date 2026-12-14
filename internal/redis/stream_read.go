package redis

import (
	"math"
	"strconv"
	"time"

	"github.com/tidwall/redcon"
)

const (
	errStreamTimeout = "ERR timeout is not an integer or out of range"
	errStreamRetired = "ERR tenant changed"
	errStreamStopped = "UNBLOCKED server shutting down"
)

type streamRead struct {
	keys, ids       []string
	cursors         []StreamID
	count           int
	grouped, noAck  bool
	group, consumer string
	groups          []*StreamGroup
	block           bool
	deadline        time.Time // 零值且已指定 BLOCK 表示无限等待
	waiter          *streamWaiter
	disconnected    <-chan struct{}
	canceled        bool
}

type streamReadResult struct {
	key     string
	entries []StreamEntry
}

func (r *streamRead) parse(args []string) string {
	i := 0
	if r.grouped {
		if len(args) < 6 || !equalsIgnoreCase(args[0], "GROUP") {
			return "ERR Missing GROUP keyword or consumer/group name in XREADGROUP"
		}
		r.group, r.consumer = args[1], args[2]
		i = 3
	}
	for ; i < len(args) && !equalsIgnoreCase(args[i], "STREAMS"); i++ {
		switch {
		case equalsIgnoreCase(args[i], "COUNT") && i+1 < len(args):
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || strconv.Itoa(n) != args[i] {
				return errMsgNotInteger
			}
			r.count = n
		case equalsIgnoreCase(args[i], "BLOCK") && i+1 < len(args):
			i++
			ms, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || strconv.FormatInt(ms, 10) != args[i] || ms > math.MaxInt64/int64(time.Millisecond) {
				return errStreamTimeout
			}
			if ms < 0 {
				return "ERR timeout is negative"
			}
			r.block, r.deadline = true, time.Time{}
			if ms > 0 {
				r.deadline = time.Now().Add(time.Duration(ms) * time.Millisecond)
			}
		case r.grouped && equalsIgnoreCase(args[i], "NOACK"):
			r.noAck = true
		default:
			return errMsgSyntax
		}
	}
	if i == len(args) {
		return errMsgSyntax
	}
	rest := args[i+1:]
	if len(rest) == 0 || len(rest)%2 != 0 {
		if r.grouped {
			return "ERR Unbalanced XREADGROUP list of streams: for each stream key an ID or '>' must be specified."
		}
		return "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified."
	}
	r.keys, r.ids = rest[:len(rest)/2], rest[len(rest)/2:]
	r.cursors = make([]StreamID, len(r.ids))
	for j, raw := range r.ids {
		if (r.grouped && raw == ">") || (!r.grouped && raw == "$") {
			continue
		}
		cursor, ok := parseStreamIDWithDefault(raw, 0)
		if !ok {
			return errMsgStreamBadID
		}
		r.cursors[j] = cursor
		if r.grouped {
			// 历史流始终返回数组（可能为空）。即使混有 > 也不会进入等待。
			r.block = false
		}
	}
	return ""
}

func writeStreamNull(conn redcon.Conn) {
	if isRESP3(conn) {
		conn.WriteNull()
	} else {
		writeNullArray(conn)
	}
}

func writeStreamResults(conn redcon.Conn, results []streamReadResult) {
	if len(results) == 0 {
		writeStreamNull(conn)
		return
	}
	resp3 := isRESP3(conn)
	if resp3 {
		writeMapLen(conn, len(results))
	} else {
		conn.WriteArray(len(results))
	}
	for _, result := range results {
		if !resp3 {
			conn.WriteArray(2)
		}
		conn.WriteBulkString(result.key)
		writeStreamEntries(conn, result.entries)
	}
}

func (s *Server) readStreams(conn redcon.Conn, t *TenantStore, index int, args []string, grouped bool) {
	r := streamRead{grouped: grouped}
	if msg := r.parse(args); msg != "" {
		conn.WriteError(msg)
		return
	}
	if shouldNotBlock(conn) {
		// EXEC、Lua、旧日志和副本应用已有外层屏障，执行一次并交回确定性效果。
		r.block = false
		r.try(s, conn, t, index)
		return
	}
	if r.block && grouped {
		r.groups = make([]*StreamGroup, len(r.keys))
	}
	done := r.attempt(s, conn, t, index, args)
	if r.waiter != nil {
		defer t.blocking.unregisterStreams(index, r.keys, r.waiter)
	}
	if done {
		return
	}

	// 到此所有数据锁、事务屏障和 AOF 顺序锁均已释放。先冲刷前序流水线回复。
	disconnected, stop := watchStreamConnection(conn)
	defer func() {
		stop()
		if r.canceled {
			// 已断开的读者没有回复帧。丢弃已解析的流水线并结束读循环，
			// 防止预读的后续命令在取消后仍被执行。此处已释放所有数据锁。
			getConnCtx(conn).outcome.failed = true
			conn.ReadPipeline()
			_ = conn.Close()
		}
	}()
	r.disconnected = disconnected
	var timeout <-chan time.Time
	if !r.deadline.IsZero() {
		timer := time.NewTimer(time.Until(r.deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	for {
		select {
		case <-disconnected:
			r.canceled = true
			return
		case <-s.shutdown:
			conn.WriteError(errStreamStopped)
			return
		case <-r.waiter.retired:
			conn.WriteError(errStreamRetired)
			return
		case <-timeout:
			writeStreamNull(conn)
			return
		case <-r.waiter.ready:
			if r.attempt(s, conn, t, index, args) {
				return
			}
		}
	}
}

// attempt 只在单次读取时持有屏障。XREAD 在从库也能等，XREADGROUP 的写入
// 复用普通写的日志确认，只有命中才记录效果，绝不把 BLOCK 本身写进日志。
func (r *streamRead) attempt(s *Server, conn redcon.Conn, t *TenantStore, index int, args []string) bool {
	shard := t.txMu.RLock(connectionID(conn))
	defer t.txMu.RUnlock(shard)
	if !r.grouped {
		return r.try(s, conn, t, index)
	}
	if ReplicaMode.Load() {
		conn.WriteError(errReplicaReadOnly)
		return true
	}
	var done bool
	ok := s.withWriteReply(conn, t, func(reply redcon.Conn) {
		tracked := &trackingConn{Conn: reply}
		done = r.try(s, tracked, t, index)
		if tracked.effCmd == streamEffectCommand && t.StorageError() == nil {
			s.stageWrite(t, index, "XREADGROUP", args, tracked.effCmd, tracked.effArgs)
		}
	})
	return done || !ok
}

// try 返回 false 表示已登记等待，尚未产生任何回复。结果切片可能引用流的
// 底层数组，持锁编码完毕才允许 XDEL/XTRIM 修改它。
func (r *streamRead) try(s *Server, conn redcon.Conn, t *TenantStore, index int) bool {
	if r.grouped {
		t.mu.Lock()
		defer t.mu.Unlock()
	} else {
		t.mu.RLock()
		defer t.mu.RUnlock()
	}
	if r.waiter != nil {
		// 信号可能与取消同时发生，重获锁期间也可能已超时。投递前再次检查。
		select {
		case <-r.disconnected:
			r.canceled = true
			return true
		case <-s.shutdown:
			conn.WriteError(errStreamStopped)
			return true
		case <-r.waiter.retired:
			conn.WriteError(errStreamRetired)
			return true
		default:
		}
		if !r.deadline.IsZero() && !time.Now().Before(r.deadline) {
			writeStreamNull(conn)
			return true
		}
	}
	if r.block {
		if current, _ := s.manager.GetTenant(t.InstanceID); current != t {
			conn.WriteError(errStreamRetired)
			return true
		}
		if r.grouped && ReplicaMode.Load() {
			conn.WriteError(errReplicaReadOnly)
			return true
		}
	}
	db := t.GetDB(index)
	var results []streamReadResult
	var ok bool
	if r.grouped {
		results, ok = r.readGroup(conn, db)
	} else {
		results, ok = r.readPlain(conn, db)
	}
	if !ok {
		return true
	}
	if len(results) != 0 || !r.block {
		writeStreamResults(conn, results)
		return true
	}
	if r.waiter == nil {
		r.waiter = t.blocking.registerStreams(index, r.keys)
		// 租户表由独立锁发布。换代若早于登记，在此发现，晚于登记则关闭 retired。
		if current, _ := s.manager.GetTenant(t.InstanceID); current != t {
			conn.WriteError(errStreamRetired)
			return true
		}
	}
	return false
}
