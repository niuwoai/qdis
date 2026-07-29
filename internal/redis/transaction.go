package redis

import (
	"sync"
	"sync/atomic"

	"github.com/tidwall/redcon"
)

// watchKey 标识一个被监视的 key。同一租户内不同逻辑库的同名 key 互不影响。
type watchKey struct {
	db  int
	key string
}

// queuedCommand 是 MULTI 期间排队的一条命令。
//
// 这里不固化逻辑库编号：Redis 允许事务里出现 SELECT，且它要对后续命令生效。
// 执行时按连接的当前 selectedDB 取库，队列中的 SELECT 由 routeCommand
// 正常执行并改写连接状态，后面的命令自然就落到新库上。
type queuedCommand struct {
	name string
	args []string
}

// txState 是一条连接的事务状态。
type txState struct {
	inMulti bool
	queued  []queuedCommand

	// queueErr 记录入队阶段是否出过错（命令不存在、参数个数不合法）。
	// Redis 的语义是让整个事务作废，而不是执行到一半才发现。
	queueErr bool

	// dirty 由写命令一侧置位，因此必须是原子量：置位方持有的是
	// watchRegistry 的锁，而读取方（EXEC）持有的是租户的事务屏障锁。
	dirty    atomic.Bool
	watching []watchKey
}

// watchRegistry 维护「被监视的 key → 监视它的连接」的反向索引。
//
// 放在租户上而不是全局：WATCH 的作用域本来就限于单个租户的 keyspace，
// 按租户分表也让锁竞争局限在租户内部。
type watchRegistry struct {
	mu       sync.Mutex
	watchers map[watchKey]map[*txState]struct{}

	// active 是当前登记的监视条目总数。写命令每次成功都要通知本表，
	// 而绝大多数时刻根本没人 WATCH——先读一个原子量再决定是否拿锁，
	// 让无监视时的代价降为一次原子加载。
	active atomic.Int32
}

// watch 登记监视关系。
func (r *watchRegistry) watch(state *txState, db int, keys []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.watchers == nil {
		r.watchers = make(map[watchKey]map[*txState]struct{})
	}
	for _, key := range keys {
		wk := watchKey{db: db, key: key}
		if r.watchers[wk] == nil {
			r.watchers[wk] = make(map[*txState]struct{})
		}
		r.watchers[wk][state] = struct{}{}
		state.watching = append(state.watching, wk)
		r.active.Add(1)
	}
}

// unwatchAll 解除该连接的全部监视关系。
func (r *watchRegistry) unwatchAll(state *txState) {
	if len(state.watching) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active.Add(-int32(len(state.watching)))
	for _, wk := range state.watching {
		if set, ok := r.watchers[wk]; ok {
			delete(set, state)
			if len(set) == 0 {
				delete(r.watchers, wk)
			}
		}
	}
	state.watching = nil
}

// touch 标记这些 key 已被改动，让所有监视它们的事务作废。
func (r *watchRegistry) touch(db int, keys []string) {
	if len(keys) == 0 || r.active.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.watchers) == 0 {
		return
	}
	for _, key := range keys {
		for state := range r.watchers[watchKey{db: db, key: key}] {
			state.dirty.Store(true)
		}
	}
}

// touchAll 让全部在监视的事务作废（FLUSHDB/FLUSHALL 用：受影响的 key
// 无法从命令参数列出）。
func (r *watchRegistry) touchAll() {
	if r.active.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, set := range r.watchers {
		for state := range set {
			state.dirty.Store(true)
		}
	}
}

// txStateFor 返回连接的事务状态，必要时创建。
func txStateFor(conn redcon.Conn) *txState {
	c := getConnCtx(conn)
	if c.tx == nil {
		c.tx = &txState{}
	}
	return c.tx
}

// isTransactionCommand 报告命令是否属于事务控制指令。
func isTransactionCommand(cmd string) bool {
	switch cmd {
	case "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH":
		return true
	}
	return false
}

// reset 清空队列并退出 MULTI 状态，但不解除 WATCH。
func (tx *txState) reset() {
	tx.inMulti = false
	tx.queued = nil
	tx.queueErr = false
}

// finish 在 EXEC / DISCARD 之后收尾：清队列、解监视、清脏标记。
func (s *Server) finishTx(tenant *TenantStore, tx *txState) {
	tx.reset()
	tenant.watch.unwatchAll(tx)
	tx.dirty.Store(false)
}

// releaseWatches 在连接断开时解除其 WATCH 登记。
// 不清理的话，watchRegistry 会一直持有已死连接的 txState，既是内存泄漏，
// 也会让后续对这些 key 的写入做无谓的遍历。
func (s *Server) releaseWatches(c *connCtx) {
	if c == nil || c.tx == nil || c.instanceID == "" {
		return
	}
	tenant, err := s.manager.GetTenant(c.instanceID)
	if err != nil {
		return
	}
	tenant.watch.unwatchAll(c.tx)
}

// queueCommand 把命令放进事务队列。
//
// 入队阶段就要拒绝不存在的命令与参数个数错误：Redis 在这里返回错误并让
// 后续 EXEC 直接失败，而不是执行一半才发现问题。
func (s *Server) queueCommand(conn redcon.Conn, tx *txState, command string, args []string) {
	spec, ok := lookupCommand(command)
	if !ok {
		tx.queueErr = true
		conn.WriteError("ERR unknown command '" + command + "'")
		return
	}
	if !spec.checkArity(len(args)) {
		tx.queueErr = true
		conn.WriteError("ERR wrong number of arguments for '" + command + "' command")
		return
	}
	// 订阅相关命令会改变连接自身的模式，放进事务里没有意义也不安全
	switch command {
	case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE":
		tx.queueErr = true
		conn.WriteError("ERR " + command + " is not allowed in transactions")
		return
	}

	tx.queued = append(tx.queued, queuedCommand{
		name: command,
		args: append([]string(nil), args...),
	})
	conn.WriteString("QUEUED")
}

// cmdMulti 处理 MULTI 命令
func (s *Server) cmdMulti(conn redcon.Conn, tx *txState) {
	if tx.inMulti {
		conn.WriteError("ERR MULTI calls can not be nested")
		return
	}
	tx.inMulti = true
	tx.queued = nil
	tx.queueErr = false
	conn.WriteString("OK")
}

// cmdDiscard 处理 DISCARD 命令
func (s *Server) cmdDiscard(conn redcon.Conn, tenant *TenantStore, tx *txState) {
	if !tx.inMulti {
		conn.WriteError("ERR DISCARD without MULTI")
		return
	}
	s.finishTx(tenant, tx)
	conn.WriteString("OK")
}

// cmdWatch 处理 WATCH 命令
func (s *Server) cmdWatch(conn redcon.Conn, tenant *TenantStore, tx *txState, dbIndex int, args []string) {
	if tx.inMulti {
		conn.WriteError("ERR WATCH inside MULTI is not allowed")
		return
	}
	if len(args) == 0 {
		conn.WriteError("ERR wrong number of arguments for 'WATCH' command")
		return
	}
	tenant.watch.watch(tx, dbIndex, args)
	conn.WriteString("OK")
}

// cmdUnwatch 处理 UNWATCH 命令
func (s *Server) cmdUnwatch(conn redcon.Conn, tenant *TenantStore, tx *txState) {
	tenant.watch.unwatchAll(tx)
	tx.dirty.Store(false)
	conn.WriteString("OK")
}

// cmdExec 处理 EXEC 命令。
//
// 原子性由租户的事务屏障锁提供：普通命令在 dispatch 里持有它的读锁，
// EXEC 持有写锁，因此整批命令之间不会插入其他连接的命令。
func (s *Server) cmdExec(conn redcon.Conn, tenant *TenantStore, tx *txState) {
	if !tx.inMulti {
		conn.WriteError("ERR EXEC without MULTI")
		return
	}
	defer s.finishTx(tenant, tx)

	if tx.queueErr {
		conn.WriteError("EXECABORT Transaction discarded because of previous errors.")
		return
	}

	// 先拿屏障写锁再判断脏标记：否则「判断」与「执行」之间仍可能被写入插队
	tenant.txMu.Lock()
	defer tenant.txMu.Unlock()

	if tx.dirty.Load() {
		// 被监视的 key 在 WATCH 之后被改动过，事务作废
		conn.WriteNull()
		return
	}

	// 整批命令在 AOF 中应当连续出现，这里一次性持有 AOF 的顺序锁
	if s.aof != nil {
		s.aof.RLock()
		defer s.aof.RUnlock()
		tenant.aofMu.Lock()
		defer tenant.aofMu.Unlock()
	}

	conn.WriteArray(len(tx.queued))
	for _, qc := range tx.queued {
		// 每条都重新取当前库：队列里可能有 SELECT
		s.execQueued(conn, tenant, getSelectedDB(conn), qc)
	}
}

// execQueued 执行事务中的一条命令并处理其副作用。
func (s *Server) execQueued(conn redcon.Conn, tenant *TenantStore, dbIndex int, qc queuedCommand) {
	if isWriteCommand(qc.name, qc.args) {
		if err := tenant.CheckTPS(); err != nil {
			conn.WriteError("ERR tps limit exceeded")
			return
		}
	}

	tracked := &trackingConn{Conn: conn}
	s.routeCommand(tracked, tenant, tenant.GetDB(dbIndex), qc.name, qc.args)
	if tracked.hadError {
		return
	}

	if s.aof != nil && isPersistentWriteCommand(qc.name, qc.args) {
		s.appendEvictions(tenant)
		aofCmd, aofArgs := normalizeForAOF(qc.name, qc.args)
		if tracked.effCmd != "" {
			aofCmd, aofArgs = tracked.effCmd, tracked.effArgs
		}
		if err := s.aof.AppendRedis(tenant.InstanceID, dbIndex, aofCmd, aofArgs); err != nil {
			logAOFFailure(tenant.InstanceID, aofCmd, err)
		}
	}
	s.invalidateWatchers(tenant, dbIndex, qc.name, qc.args)
}

// invalidateWatchers 在写命令成功后让监视相关 key 的事务作废。
//
// 判定按命令声明的 key 位置来做，比在每个命令实现里插桩可靠：
// 少插一处就是一个静默的正确性漏洞。代价是有可能过度失效——例如
// `SET k v NX` 未满足条件时并没有真的改动 k，但仍会让监视 k 的事务作废。
// 过度失效只会让客户端多重试一次，方向是安全的。
func (s *Server) invalidateWatchers(tenant *TenantStore, dbIndex int, command string, args []string) {
	spec, ok := lookupCommand(command)
	if !ok || !spec.isWriteWith(args) {
		return
	}
	tenant.watch.touch(dbIndex, spec.affectedKeys(args))
}
