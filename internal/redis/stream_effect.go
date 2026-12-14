package redis

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/tidwall/redcon"
)

// 仅供 AOF 和复制回放，不能注册到客户端命令表。一次多流读取对应一条记录。
const streamEffectCommand = "__QDIS_STREAM_GROUP_V1"

// streamGroupChange 只暂存本次访问的消费者、组游标和被修改的 PEL 项。
// pending 中的 nil 表示删除。重复 ID 只记最后一次结果、一次净增量。
type streamGroupChange struct {
	key      string
	group    *StreamGroup
	consumer string
	seen     int64
	active   int64
	last     StreamID
	read     int64
	valid    bool
	ids      []StreamID
	pending  map[StreamID]*StreamPending
	delta    int64
}

func newStreamGroupChange(key string, g *StreamGroup, consumer string, now int64) *streamGroupChange {
	u := &streamGroupChange{
		key: key, group: g, consumer: consumer, seen: now, active: now,
		last: g.LastDelivered, read: g.EntriesRead, valid: g.EntriesReadValid,
	}
	if c := g.Consumers[consumer]; c != nil {
		u.active = c.ActiveTime
	} else {
		u.delta = streamConsumerSize(consumer)
	}
	return u
}

func (u *streamGroupChange) lookup(id StreamID) *StreamPending {
	if p, ok := u.pending[id]; ok {
		return p
	}
	return u.group.Pending[id]
}

func (u *streamGroupChange) set(id StreamID, p *StreamPending) {
	if u.pending == nil {
		u.pending = make(map[StreamID]*StreamPending)
	}
	if _, ok := u.pending[id]; !ok {
		u.ids = append(u.ids, id)
	}
	old := u.lookup(id)
	if old == nil && p != nil {
		u.delta += streamPendingSize(1)
	} else if old != nil && p == nil {
		u.delta -= streamPendingSize(1)
	}
	u.pending[id] = p
}

func (u *streamGroupChange) deliver(id StreamID, at, count int64) {
	u.set(id, &StreamPending{ID: id, Consumer: u.consumer, DeliveryTime: at, DeliveryCount: count})
}

// apply 在租户写锁下执行，在线提交和恢复走同一条记账路径。
func (u *streamGroupChange) apply(tenant *TenantStore) {
	g := u.group
	g.LastDelivered, g.EntriesRead, g.EntriesReadValid = u.last, u.read, u.valid
	if g.Consumers == nil {
		g.Consumers = make(map[string]*StreamConsumer)
	}
	c := g.Consumers[u.consumer]
	if c == nil {
		c = &StreamConsumer{Name: u.consumer, Pending: make(map[StreamID]struct{})}
		g.Consumers[c.Name] = c
	}
	c.SeenTime, c.ActiveTime = u.seen, u.active
	for _, id := range u.ids {
		if p := u.pending[id]; p != nil {
			g.setPending(p, c)
		} else {
			g.removePending(id)
		}
	}
	tenant.usedBytes += u.delta
}

// commitStreamChanges 在提交前一次性检查所有流的净成本。已持有租户写锁，
// 任何一个参与键都不能在检查配额时成为淘汰对象。
func commitStreamChanges(conn redcon.Conn, tenant *TenantStore, db *RedisDB, changes ...*streamGroupChange) bool {
	var delta int64
	argCount := 2 + len(changes)*streamEffectHeader
	for _, u := range changes {
		delta += u.delta
		argCount += len(u.ids) * streamEffectItem
	}
	if delta > 0 {
		keys := make([]string, len(changes))
		for i, u := range changes {
			keys[i] = u.key
		}
		if !tenant.hasRoomExceptUnsafe(delta, db, keys...) {
			conn.WriteError(errMsgMemoryLimit)
			return false
		}
	}
	for _, u := range changes {
		u.apply(tenant)
		// XREADGROUP 的键数和位置取决于 STREAMS 子句，只有提交的流需要通知。
		tenant.watch.touch(db.index, []string{u.key})
	}
	if _, ok := conn.(effectRecorder); ok {
		args := make([]string, 0, argCount)
		args = append(args, changes[0].group.Name, changes[0].consumer)
		for _, u := range changes {
			args = u.appendEffect(args)
		}
		recordEffect(conn, streamEffectCommand, args)
	}
	return true
}

// 每个流的头部依次为键、游标、已读数及有效位、消费者两种时间和 PEL 变更数。
// 每项记录 ID、绝对投递时间和次数，两个空字段表示删除。保留原始键名和
// 消费者名的字节，由外层 AOF 编码统一处理二进制参数。
const (
	streamEffectHeader = 7
	streamEffectItem   = 3
)

func (u *streamGroupChange) appendEffect(args []string) []string {
	args = append(args, u.key, u.last.String(), strconv.FormatInt(u.read, 10), strconv.FormatBool(u.valid),
		strconv.FormatInt(u.seen, 10), strconv.FormatInt(u.active, 10), strconv.Itoa(len(u.ids)))
	for _, id := range u.ids {
		if p := u.pending[id]; p != nil {
			args = append(args, id.String(), strconv.FormatInt(p.DeliveryTime, 10), strconv.FormatInt(p.DeliveryCount, 10))
		} else {
			args = append(args, id.String(), "", "")
		}
	}
	return args
}

// replayStreamEffect 只安装已确认的结果，不重新判定时间、配额及淘汰策略。
// 旧版原始命令继续交给原路由。所有分段校验完再提交，拒绝半条效果。
func replayStreamEffect(tenant *TenantStore, db *RedisDB, command string, args []string) (bool, error) {
	if command != streamEffectCommand {
		return false, nil
	}
	if len(args) < 2+streamEffectHeader {
		return true, errors.New("stream effect: missing group or stream header")
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	group, consumer := args[0], args[1]
	args = args[2:]
	var changes []*streamGroupChange
	seen := make(map[string]bool)
	for len(args) != 0 {
		if seen[args[0]] {
			return true, errors.New("stream effect: duplicate stream")
		}
		seen[args[0]] = true
		u, err := decodeStreamChange(db, group, consumer, args)
		if err != nil {
			return true, fmt.Errorf("stream effect: stream %d: %w", len(changes), err)
		}
		changes = append(changes, u)
		args = args[streamEffectHeader+len(u.ids)*streamEffectItem:]
	}
	for _, u := range changes {
		u.apply(tenant)
	}
	return true, nil
}

func decodeStreamChange(db *RedisDB, group, consumer string, args []string) (*streamGroupChange, error) {
	if len(args) < streamEffectHeader {
		return nil, errors.New("truncated header")
	}
	st, ok := db.streamVal(args[0])
	if !ok {
		return nil, errors.New("missing stream")
	}
	g, ok := st.group(group)
	if !ok {
		return nil, errors.New("missing group")
	}
	last, validID := ParseStreamID(args[1])
	read, readErr := strconv.ParseInt(args[2], 10, 64)
	valid, validErr := strconv.ParseBool(args[3])
	seen, seenErr := strconv.ParseInt(args[4], 10, 64)
	active, activeErr := strconv.ParseInt(args[5], 10, 64)
	n, countErr := strconv.Atoi(args[6])
	if !validID || readErr != nil || validErr != nil || seenErr != nil || activeErr != nil ||
		countErr != nil || n < 0 || n > (len(args)-streamEffectHeader)/streamEffectItem {
		return nil, errors.New("invalid header or pending count")
	}
	u := newStreamGroupChange(args[0], g, consumer, seen)
	u.last, u.read, u.valid, u.active = last, read, valid, active
	args = args[streamEffectHeader:]
	for i := 0; i < n; i++ {
		id, ok := ParseStreamID(args[0])
		if _, duplicate := u.pending[id]; !ok || id.IsZero() || duplicate {
			return nil, fmt.Errorf("invalid or duplicate pending ID at %d", i)
		}
		if args[1] == "" && args[2] == "" {
			u.set(id, nil)
		} else {
			at, timeErr := strconv.ParseInt(args[1], 10, 64)
			count, retryErr := strconv.ParseInt(args[2], 10, 64)
			if timeErr != nil || retryErr != nil || count < 0 {
				return nil, fmt.Errorf("invalid pending state at %d", i)
			}
			u.deliver(id, at, count)
		}
		args = args[streamEffectItem:]
	}
	return u, nil
}
