package redis

import (
	"strconv"
	"sync"
	"time"

	"github.com/tidwall/redcon"
)

// blockingRegistry 维护「列表 key → 正在等待它的连接」的 FIFO 队列。
//
// 关键约束：**注册等待者必须与「列表为空」的判定处在同一个 tenant.mu 临界区内**。
// 否则「判空 → 释放锁 → 注册」之间插入的一次 LPUSH 不会看到这个等待者，
// 客户端会一直等到超时——数据明明已经到了却收不到，属于静默故障。
// 因此本类型的方法一律要求调用方已持有 tenant 写锁。
type blockingRegistry struct {
	mu     sync.Mutex
	queues map[watchKey][]*listWaiter
}

// listWaiter 是一个被阻塞的客户端。
type listWaiter struct {
	// signal 容量为 1，唤醒是非阻塞投递：唤醒方持有 tenant 写锁，绝不能在此阻塞
	signal chan struct{}
	keys   []watchKey
}

func newListWaiter(dbIndex int, keys []string) *listWaiter {
	w := &listWaiter{
		signal: make(chan struct{}, 1),
		keys:   make([]watchKey, 0, len(keys)),
	}
	for _, k := range keys {
		w.keys = append(w.keys, watchKey{db: dbIndex, key: k})
	}
	return w
}

// register 把等待者按 FIFO 追加到它关心的每个 key 的队尾。
//
// 调用方必须已持有 tenant 写锁，且必须与「列表为空」的判定处在**同一次持锁**内。
// 分两次加锁会留下缝隙，恰好落在缝隙里的 push 不会唤醒任何人。
func (r *blockingRegistry) register(w *listWaiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.queues == nil {
		r.queues = make(map[watchKey][]*listWaiter)
	}
	for _, wk := range w.keys {
		r.queues[wk] = append(r.queues[wk], w)
	}
}

// unregister 把等待者从所有队列中摘除。
func (r *blockingRegistry) unregister(w *listWaiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, wk := range w.keys {
		queue := r.queues[wk]
		for i, item := range queue {
			if item == w {
				r.queues[wk] = append(queue[:i], queue[i+1:]...)
				break
			}
		}
		if len(r.queues[wk]) == 0 {
			delete(r.queues, wk)
		}
	}
}

// waiterCount 返回当前被阻塞的连接数（供 INFO 暴露）。
// 同一连接监听多个 key 时会在多个队列里各出现一次，这里按连接去重。
func (r *blockingRegistry) waiterCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := make(map[*listWaiter]struct{})
	for _, queue := range r.queues {
		for _, w := range queue {
			seen[w] = struct{}{}
		}
	}
	return len(seen)
}

// signalReady 唤醒等待该 key 的前 n 个连接（按 FIFO）。
// 调用方必须已持有 tenant 写锁，这样「元素入列」与「唤醒」对等待者而言是原子的。
func (r *blockingRegistry) signalReady(dbIndex int, key string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	queue := r.queues[watchKey{db: dbIndex, key: key}]
	for i := 0; i < len(queue) && i < n; i++ {
		select {
		case queue[i].signal <- struct{}{}:
		default: // 已有未消费的唤醒信号，无需重复投递
		}
	}
}

// signalListReady 在列表新增元素后唤醒等待者。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) signalListReady(key string, added int) {
	db.tenant.blocking.signalReady(db.index, key, added)
}

// parseTimeout 解析阻塞命令的超时参数（秒，可带小数）。
// 0 表示无限等待。返回 ok=false 表示参数非法。
func parseTimeout(arg string) (time.Duration, bool) {
	seconds, err := strconv.ParseFloat(arg, 64)
	if err != nil {
		return 0, false
	}
	if seconds < 0 {
		return 0, false
	}
	return time.Duration(seconds * float64(time.Second)), true
}

// blockingPopResult 是一次成功弹出的结果。
type blockingPopResult struct {
	key   string
	value string
}

// cmdBLPop 处理 BLPOP 命令
func (s *Server) cmdBLPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.blockingPop(conn, tenant, db, args, true, "BLPOP")
}

// cmdBRPop 处理 BRPOP 命令
func (s *Server) cmdBRPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	s.blockingPop(conn, tenant, db, args, false, "BRPOP")
}

// blockingPop 是 BLPOP / BRPOP 的共同实现。
func (s *Server) blockingPop(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string, front bool, cmdName string) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + cmdName + "' command")
		return
	}
	keys := args[:len(args)-1]
	timeout, ok := parseTimeout(args[len(args)-1])
	if !ok {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	attempt := func(waiter *listWaiter) (*blockingPopResult, bool, string) {
		return s.tryPopFromAny(tenant, db, keys, front, waiter)
	}
	result, errMsg := s.waitForList(conn, tenant, db, keys, timeout, attempt)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if result == nil {
		writeNullArray(conn)
		return
	}
	conn.WriteArray(2)
	conn.WriteBulkString(result.key)
	conn.WriteBulkString(result.value)
}

// cmdBLMove 处理 BLMOVE 命令
func (s *Server) cmdBLMove(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 5 {
		conn.WriteError("ERR wrong number of arguments for 'BLMOVE' command")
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
	s.blockingMove(conn, tenant, db, args[0], args[1], fromFront, toFront, args[4])
}

// cmdBRPopLPush 处理 BRPOPLPUSH 命令（等价于 BLMOVE src dst RIGHT LEFT）
func (s *Server) cmdBRPopLPush(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'BRPOPLPUSH' command")
		return
	}
	s.blockingMove(conn, tenant, db, args[0], args[1], false, true, args[2])
}

// blockingMove 是 BLMOVE / BRPOPLPUSH 的共同实现。
func (s *Server) blockingMove(conn redcon.Conn, tenant *TenantStore, db *RedisDB, srcKey, dstKey string, fromFront, toFront bool, timeoutArg string) {
	timeout, ok := parseTimeout(timeoutArg)
	if !ok {
		conn.WriteError("ERR timeout is not a float or out of range")
		return
	}

	attempt := func(waiter *listWaiter) (*blockingPopResult, bool, string) {
		return s.tryMoveBetweenLists(tenant, db, srcKey, dstKey, fromFront, toFront, waiter)
	}
	result, errMsg := s.waitForList(conn, tenant, db, []string{srcKey}, timeout, attempt)
	if errMsg != "" {
		conn.WriteError(errMsg)
		return
	}
	if result == nil {
		conn.WriteNull()
		return
	}
	conn.WriteBulkString(result.value)
}

// waitForList 是阻塞命令的公共等待循环。
//
// attempt 返回 (结果, 是否命中, 错误信息)。每一轮都重新尝试：
// 唤醒不等于一定拿得到，可能被同一时刻的非阻塞 LPOP 抢先，这时继续等。
//
// 等待期间不持有任何锁——尤其是事务屏障读锁。若在阻塞时握着它，
// 任何一个 EXEC 都会被卡到超时为止。
func (s *Server) waitForList(
	conn redcon.Conn,
	tenant *TenantStore,
	db *RedisDB,
	keys []string,
	timeout time.Duration,
	attempt func(waiter *listWaiter) (*blockingPopResult, bool, string),
) (*blockingPopResult, string) {
	// MULTI 内不阻塞：Redis 语义是立刻按非阻塞版本返回，
	// 否则整个事务会连同租户屏障一起卡住。
	//
	// 这里直接调 attempt 而不走 attemptWithLocks：EXEC 已经持有事务屏障的
	// 写锁与 AOF 顺序锁，再取一次读锁会自锁（Go 的 RWMutex 不可重入）。
	if tx := getConnCtx(conn).tx; tx != nil && tx.inMulti {
		result, ok, errMsg := attempt(nil)
		if errMsg != "" {
			return nil, errMsg
		}
		if !ok {
			return nil, ""
		}
		return result, ""
	}

	var deadline <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadline = timer.C
	}

	for {
		waiter := newListWaiter(db.index, keys)
		result, ok, errMsg := s.attemptWithLocks(tenant, db, attempt, waiter)
		if errMsg != "" {
			tenant.blocking.unregister(waiter)
			return nil, errMsg
		}
		if ok {
			tenant.blocking.unregister(waiter)
			return result, ""
		}

		select {
		case <-waiter.signal:
			tenant.blocking.unregister(waiter)
		case <-deadline:
			tenant.blocking.unregister(waiter)
			return nil, ""
		case <-s.shutdown:
			tenant.blocking.unregister(waiter)
			return nil, ""
		}
	}
}

// attemptWithLocks 在完整的锁序下尝试一次操作；未命中且 waiter 非 nil 时，
// 在同一个临界区内完成注册，杜绝「判空与注册之间被插入一次 push」导致的丢唤醒。
//
// 锁序与普通写命令保持一致：txMu → aof.seq → tenant.aofMu → tenant.mu。
func (s *Server) attemptWithLocks(
	tenant *TenantStore,
	db *RedisDB,
	attempt func(waiter *listWaiter) (*blockingPopResult, bool, string),
	waiter *listWaiter,
) (*blockingPopResult, bool, string) {
	// 阻塞命令频率低，固定用 0 号片即可：读者持任意一片都与 EXEC 正确互斥，
	// 分片只是性能手段，不影响互斥语义
	txShard := tenant.txMu.RLock(0)
	defer tenant.txMu.RUnlock(txShard)

	if s.aof != nil {
		s.aof.RLock()
		defer s.aof.RUnlock()
		tenant.aofMu.Lock()
		defer tenant.aofMu.Unlock()
	}

	// waiter 交给 attempt：注册必须与「判空」在同一次持锁内完成，
	// 在这里补一次 Lock 会留下缝隙，落在缝隙里的 push 不会唤醒任何人。
	result, ok, errMsg := attempt(waiter)
	if errMsg != "" {
		return nil, false, errMsg
	}
	if !ok {
		return nil, false, ""
	}
	return result, true, ""
}

// tryPopFromAny 按参数顺序尝试从第一个非空列表弹出一个元素。
// 调用方需已按锁序持有 AOF 相关锁。
func (s *Server) tryPopFromAny(tenant *TenantStore, db *RedisDB, keys []string, front bool, waiter *listWaiter) (*blockingPopResult, bool, string) {
	tenant.mu.Lock()

	for _, key := range keys {
		db.expireIfNeededUnsafe(key)
		if db.wrongTypeUnsafe(key, TypeList) {
			tenant.mu.Unlock()
			return nil, false, ErrMsgWrongType
		}
		list, exists := db.listVal(key)
		if !exists || list.Len() == 0 {
			continue
		}

		var value string
		if front {
			value, _ = list.PopFront()
		} else {
			value, _ = list.PopBack()
		}
		tenant.usedBytes -= listElementSize(value)
		if tenant.usedBytes < 0 {
			tenant.usedBytes = 0
		}
		db.releaseListIfEmpty(key, list)
		tenant.mu.Unlock()

		s.recordBlockingPop(tenant, db.index, key, front)
		s.invalidateWatchers(tenant, db.index, popCommandName(front), []string{key})
		return &blockingPopResult{key: key, value: value}, true, ""
	}

	// 全部为空：在同一次持锁内登记等待，之后到来的 push 必然能看到它
	if waiter != nil {
		tenant.blocking.register(waiter)
	}
	tenant.mu.Unlock()
	return nil, false, ""
}

// tryMoveBetweenLists 尝试执行一次 LMOVE，源为空时返回未命中。
func (s *Server) tryMoveBetweenLists(tenant *TenantStore, db *RedisDB, srcKey, dstKey string, fromFront, toFront bool, waiter *listWaiter) (*blockingPopResult, bool, string) {
	tenant.mu.Lock()

	db.expireIfNeededUnsafe(srcKey)
	db.expireIfNeededUnsafe(dstKey)
	if db.wrongTypeUnsafe(srcKey, TypeList) || db.wrongTypeUnsafe(dstKey, TypeList) {
		tenant.mu.Unlock()
		return nil, false, ErrMsgWrongType
	}

	src, exists := db.listVal(srcKey)
	if !exists || src.Len() == 0 {
		if waiter != nil {
			tenant.blocking.register(waiter)
		}
		tenant.mu.Unlock()
		return nil, false, ""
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
		db.releaseListIfEmpty(srcKey, src)
	}
	// 目的列表新增了元素，可能有连接正等着它
	db.signalListReady(dstKey, 1)
	tenant.mu.Unlock()

	s.recordBlockingMove(tenant, db.index, srcKey, dstKey, fromFront, toFront)
	s.invalidateWatchers(tenant, db.index, "LMOVE", []string{srcKey, dstKey})
	return &blockingPopResult{key: srcKey, value: value}, true, ""
}

func popCommandName(front bool) string {
	if front {
		return "LPOP"
	}
	return "RPOP"
}

func sideName(front bool) string {
	if front {
		return "LEFT"
	}
	return "RIGHT"
}

// recordBlockingPop 把阻塞弹出记进 AOF。
//
// 必须改写成非阻塞形式：原样记录 BLPOP 的话，重放时会在一个空列表上
// 无限等待，服务直接起不来。
func (s *Server) recordBlockingPop(tenant *TenantStore, dbIndex int, key string, front bool) {
	if s.aof == nil {
		return
	}
	s.appendEvictions(tenant)
	cmd := popCommandName(front)
	if err := s.aof.AppendRedis(tenant.InstanceID, dbIndex, cmd, []string{key}); err != nil {
		logAOFFailure(tenant.InstanceID, cmd, err)
	}
}

// recordBlockingMove 把阻塞搬运记成非阻塞的 LMOVE。
func (s *Server) recordBlockingMove(tenant *TenantStore, dbIndex int, srcKey, dstKey string, fromFront, toFront bool) {
	if s.aof == nil {
		return
	}
	s.appendEvictions(tenant)
	args := []string{srcKey, dstKey, sideName(fromFront), sideName(toFront)}
	if err := s.aof.AppendRedis(tenant.InstanceID, dbIndex, "LMOVE", args); err != nil {
		logAOFFailure(tenant.InstanceID, "LMOVE", err)
	}
}

// writeNullArray 输出 RESP 的空数组（*-1）。
// BLPOP 超时返回的是空数组而非空字符串，部分客户端会据此区分。
func writeNullArray(conn redcon.Conn) {
	conn.WriteRaw([]byte("*-1\r\n"))
}

// isBlockingCommand 报告命令是否可能阻塞。
func isBlockingCommand(cmd string) bool {
	switch cmd {
	case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH":
		return true
	}
	return false
}
