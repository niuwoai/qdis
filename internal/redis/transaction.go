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
// EXEC 按连接的当前 selectedDB 逐条取库，只有成功执行 SELECT 才切换库。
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
	dirty atomic.Bool
	// 以首次 WATCH 时的逻辑存在性为准。重复 WATCH 不能刷新已过期键的基线。
	watching map[watchKey]bool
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

// watch 登记已知存在的键。业务连接通过 watchKeys 同步记录键的可见性。
func (r *watchRegistry) watch(state *txState, db int, keys []string) {
	r.watchKeys(state, db, keys, nil)
}

// watchKeys 的调用方已持有租户数据锁。锁顺序与过期、淘汰一致。
func (r *watchRegistry) watchKeys(state *txState, index int, keys []string, db *RedisDB) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.watchers == nil {
		r.watchers = make(map[watchKey]map[*txState]struct{})
	}
	if state.watching == nil {
		state.watching = make(map[watchKey]bool, len(keys))
	}
	for _, key := range keys {
		wk := watchKey{db: index, key: key}
		if _, watched := state.watching[wk]; watched {
			continue
		}
		if r.watchers[wk] == nil {
			r.watchers[wk] = make(map[*txState]struct{})
		}
		r.watchers[wk][state] = struct{}{}
		state.watching[wk] = db == nil || (db.entries[key] != nil && !db.keyExpiredNowUnsafe(key))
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
	for wk := range state.watching {
		if set, ok := r.watchers[wk]; ok {
			delete(set, state)
			if len(set) == 0 {
				delete(r.watchers, wk)
			}
		}
	}
	state.watching = nil
}

// touchWrite 使用确定性写效果的键集合，例如 DEL 命中的子集、LMPOP 实际命中的列表。
func (r *watchRegistry) touchWrite(db int, spec commandSpec, args []string, effect string, effectArgs []string) {
	if effect == effectNoop || effect == streamEffectCommand || r.active.Load() == 0 {
		return
	}
	if effect != "" {
		if effective, ok := lookupCommand(effect); ok {
			spec, args = effective, effectArgs
		}
	}
	r.touch(db, spec.affectedKeys(args))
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

// 清库只改变监视时存在的键。缺失键若被创建，写入时已由 touch 通知。
func (r *watchRegistry) touchDB(index int) { r.touchFlushed(&index) }
func (r *watchRegistry) touchAll()         { r.touchFlushed(nil) }

func (r *watchRegistry) touchFlushed(index *int) {
	if r.active.Load() == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for wk, set := range r.watchers {
		if index != nil && wk.db != *index {
			continue
		}
		for state := range set {
			if state.watching[wk] {
				state.dirty.Store(true)
			}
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
		conn.WriteError(errWrongArgs(command))
		return
	}
	if ReplicaMode.Load() && spec.isWriteWith(args) {
		tx.queueErr = true
		conn.WriteError(errReplicaReadOnly)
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
		conn.WriteError(errWrongArgs("WATCH"))
		return
	}
	// 普通命令可能在释放数据锁后才发出变更通知。登记时持有屏障写锁，
	// 保证前一条写的通知已结束，也避免在另一个 EXEC 的两条命令之间登记。
	tenant.txMu.Lock()
	defer tenant.txMu.Unlock()
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	db := tenant.GetDB(dbIndex)
	if !ReplicaMode.Load() {
		// 先清理已过期的键，使此前的监视失效。本次 WATCH 从缺失状态开始。
		// 副本还可能回放过期前的历史命令，不能在这里删除原值。
		for _, key := range args {
			db.expireIfNeededUnsafe(key)
		}
		if tenant.writeStorageError(conn) {
			return
		}
	}
	tenant.watch.watchKeys(tx, dbIndex, args, db)
	conn.WriteString("OK")
}

// watchesChanged 在 EXEC 已经独占事务屏障时复核每个原库中的键。
// 即使没有命令读过到期键、后台也尚未回收，逻辑存在性仍会发生变化。
func (tx *txState) watchesChanged(tenant *TenantStore) bool {
	if tx.dirty.Load() {
		return true
	}
	if len(tx.watching) == 0 {
		return false
	}
	tenant.mu.RLock()
	defer tenant.mu.RUnlock()
	for wk, existed := range tx.watching {
		db := tenant.GetDB(wk.db)
		if present := db.entries[wk.key] != nil && !db.keyExpiredNowUnsafe(wk.key); present != existed {
			return true
		}
	}
	return false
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

	if tx.watchesChanged(tenant) {
		conn.WriteNull()
		return
	}

	// 写事务的回复与整批效果一起提交，不能先把数组头发给客户端。
	execute := func(reply redcon.Conn) {
		reply.WriteArray(len(tx.queued))
		for _, qc := range tx.queued {
			s.execQueued(reply, tenant, getSelectedDB(reply), qc)
		}
	}
	for _, qc := range tx.queued {
		if isWriteCommand(qc.name, qc.args) {
			// 入队后可能已经切换角色，必须在执行第一条 SELECT 或写入前拒绝整批。
			if ReplicaMode.Load() {
				conn.WriteError(errReplicaReadOnly)
				return
			}
			s.withWriteReply(conn, tenant, execute)
			return
		}
	}
	execute(conn)
}

// execQueued 执行事务中的一条命令并处理其副作用。
func (s *Server) execQueued(conn redcon.Conn, tenant *TenantStore, dbIndex int, qc queuedCommand) {
	if isWriteCommand(qc.name, qc.args) {
		if err := tenant.CheckTPS(); err != nil {
			conn.WriteError("ERR tps limit exceeded")
			return
		}
	}

	switch qc.name {
	case "SELECT":
		s.cmdSelect(conn, qc.args)
		return
	case "PING":
		s.cmdPing(conn, qc.args)
		return
	}
	tracked := &trackingConn{Conn: conn}
	if s.aof.Load() != nil && isWriteCommand(qc.name, qc.args) {
		tenant.journal.startCommand()
	}
	s.routeCommand(tracked, tenant, tenant.GetDB(dbIndex), qc.name, qc.args)
	if tracked.hadError {
		return
	}

	s.stageWrite(tenant, dbIndex, qc.name, qc.args, tracked.effCmd, tracked.effArgs)
	// 阻塞命令和脚本由实际写入路径通知。
	if spec, ok := lookupCommand(qc.name); ok && spec.isWriteWith(qc.args) && !isBlockingCommand(qc.name) && !isScriptCommand(qc.name) {
		tenant.watch.touchWrite(dbIndex, spec, qc.args, tracked.effCmd, tracked.effArgs)
	}
}

// invalidateWatchers 在写命令生效后让监视相关 key 的事务作废。
func (s *Server) invalidateWatchers(tenant *TenantStore, dbIndex int, command string, args []string) {
	spec, ok := lookupCommand(command)
	if !ok || !spec.isWriteWith(args) {
		return
	}
	tenant.watch.touch(dbIndex, spec.affectedKeys(args))
}
