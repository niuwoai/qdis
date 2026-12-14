package redis

import (
	"strconv"
	"sync/atomic"
	"time"

	"github.com/tidwall/redcon"
)

const (
	errReplicaReadOnly = "READONLY You can't write against a read only replica."
	errAOFWrite        = "MISCONF persistence failed; write outcome unknown, check server status before retrying"
	errAOFDown         = "MISCONF persistence unavailable; writes disabled"
	batchCommand       = "__QDIS_BATCH_V1"
	batchFields        = 4 // db、时间、命令名、参数个数；之后是原始字节串参数
)

// 一个指针同时发布日志与它的故障状态。异步刷盘错误由真实日志上报，
// 同步返回的错误即使来自不支持健康查询的实现，也会阻止后续写入。
type logTarget struct {
	AOFLogger
	failed atomic.Bool
}

type logHealth interface{ HealthError() error }
type timedAppender interface {
	AppendRedisAt(instanceID string, db int, command string, args []string, atUnixNano int64) error
}

func (l *logTarget) unhealthy() bool {
	if l.failed.Load() {
		return true
	}
	h, ok := l.AOFLogger.(logHealth)
	return ok && h.HealthError() != nil
}

// 调用方在数据锁内记录最终结果，回放无需重新检查 NX/XX 或计算相对 TTL。
func (db *RedisDB) recordStringEffect(conn redcon.Conn, key, value string) {
	if at, ok := db.ttlKeys[key]; ok {
		recordEffect(conn, "SET", []string{key, value, "PXAT", strconv.FormatInt(at/int64(time.Millisecond), 10)})
	} else {
		recordEffect(conn, "SET", []string{key, value})
	}
}

type writeEffect struct {
	db   int
	at   int64
	cmd  string
	args []string
}

// 单一效果沿用原来的命令记录；多个效果共用一条有边界的日志，
// 防止断电留下半个 EXEC / Lua / 淘汰+写入。参数只保留到当前请求结束。
type writeJournal struct {
	first     writeEffect
	more      []writeEffect
	startedAt int64
}

// 在命令执行前取时。慢磁盘或回复编码不能把已生效的 PERSIST 推迟到 TTL 之后。
func (j *writeJournal) startCommand() { j.startedAt = time.Now().UnixNano() }

func (j *writeJournal) add(db int, cmd string, args []string) {
	e := writeEffect{db: db, cmd: cmd, args: args, at: j.startedAt}
	if j.first.cmd == "" {
		j.first = e
	} else {
		j.more = append(j.more, e)
	}
}

func (e writeEffect) encode(out []string) []string {
	out = append(out, strconv.Itoa(e.db), strconv.FormatInt(e.at, 10), e.cmd, strconv.Itoa(len(e.args)))
	return append(out, e.args...)
}

func (j *writeJournal) commit(log *logTarget, id string) error {
	e := j.first
	if e.cmd == "" {
		return nil
	}
	if len(j.more) != 0 {
		args := e.encode(nil)
		for _, next := range j.more {
			args = next.encode(args)
		}
		e.cmd, e.args = batchCommand, args
	}
	if timed, ok := log.AOFLogger.(timedAppender); ok {
		return timed.AppendRedisAt(id, e.db, e.cmd, e.args, e.at)
	}
	return log.AppendRedis(id, e.db, e.cmd, e.args)
}

// 调用方已经持有事务屏障。阻塞命令只在每次实际尝试期间持有这些锁。
func (s *Server) beginEffects(t *TenantStore) (*logTarget, string) {
	if t.StorageError() != nil {
		return nil, errMsgDiskKV
	}
	log := s.aof.Load()
	if log == nil {
		return nil, ""
	}
	log.RLock()
	t.aofMu.Lock()
	current, _ := s.manager.GetTenant(t.InstanceID)
	if current != t || log.unhealthy() || t.StorageError() != nil {
		t.aofMu.Unlock()
		log.RUnlock()
		if current != t {
			return nil, "ERR tenant changed"
		}
		if t.StorageError() != nil {
			return nil, errMsgDiskKV
		}
		return nil, errAOFDown
	}
	t.journal.startCommand()
	return log, ""
}

func (l *logTarget) release(t *TenantStore) {
	if l == nil {
		return
	}
	t.journal = writeJournal{}
	t.aofMu.Unlock()
	l.RUnlock()
}

func (l *logTarget) finish(t *TenantStore) string {
	if t.StorageError() != nil {
		return errMsgDiskKV
	}
	if l == nil {
		return ""
	}
	if err := t.journal.commit(l, t.InstanceID); err != nil {
		l.failed.Store(true)
		logAOFFailure(t.InstanceID, t.journal.first.cmd, err)
		return errAOFWrite
	}
	return ""
}

// 只在持有本租户顺序锁的已授权写入路径调用。阻塞操作在命中的那次
// 尝试里记录确定效果；脚本自身不再追加原始阻塞命令或 EVAL。
func (s *Server) stageWrite(t *TenantStore, db int, cmd string, args []string, replacement string, replacementArgs []string) {
	if s.aof.Load() == nil || !isPersistentWriteCommand(cmd, args) {
		return
	}
	for _, ev := range t.DrainEvictions() {
		t.journal.add(ev.db, "DEL", []string{ev.key})
	}
	if replacement == effectNoop {
		return
	}
	if replacement != "" {
		cmd, args = replacement, replacementArgs
	} else if cmd == "SETNX" {
		cmd = "SET"
	} else {
		cmd, args = normalizeForAOF(cmd, args)
	}
	t.journal.add(db, cmd, args)
}

// 普通 memory 命令无日志时仍直接输出。需要持久化确认时先攒完整 RESP 帧，
// 避免在已经发送 OK 或 EXEC 数组头后才发现 I/O 错误，破坏后续流水线。
// 返回 false 表示已向连接报告存储错误，此时阻塞命令也必须结束等待。
func (s *Server) withWriteReply(conn redcon.Conn, t *TenantStore, execute func(redcon.Conn)) bool {
	log, msg := s.beginEffects(t)
	if msg != "" {
		conn.WriteError(msg)
		return false
	}
	defer log.release(t)
	if log == nil && t.storageMode == StorageModeMemory {
		execute(conn)
		return true
	}
	out := &bufferConn{base: conn}
	if isRESP3(conn) {
		execute(&resp3Conn{Conn: out})
	} else {
		execute(out)
	}
	if msg := log.finish(t); msg != "" {
		conn.WriteError(msg)
		return false
	}
	if frame := out.take(); len(frame) != 0 {
		conn.WriteRaw(frame)
	}
	return true
}
