package redis

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/tidwall/redcon"

	"qlite-redis/internal/logger"
)

// normalizeForAOF 把带相对过期时间的写命令改写成绝对时间戳形式。
//
// AOF 重放发生在重启之后。若原样记录 `SET k v EX 30`，重放时 TTL 会以重启时刻
// 重新起算，本该早已过期的 key 会复活并再活 30 秒。改写成 PXAT 后，重放结果
// 与命令写入时的语义一致。
//
// 写处理器给出实际效果时优先使用该效果。此处只为没有指定替代命令的路径兜底。
// 重放阶段按历史时刻判断 TTL，完成整段恢复后再清理最终到期的键。
func normalizeForAOF(command string, args []string) (string, []string) {
	switch command {
	case "SET":
		if len(args) < 2 {
			return command, args
		}
		opts, errMsg := parseSetOptions("SET", args[2:], time.Now)
		if errMsg != "" || !opts.hasExp {
			return command, args
		}
		out := []string{args[0], args[1], "PXAT", strconv.FormatInt(opts.expireAt.UnixMilli(), 10)}
		if opts.nx {
			out = append(out, "NX")
		}
		if opts.xx {
			out = append(out, "XX")
		}
		if opts.get {
			out = append(out, "GET")
		}
		return command, out

	case "EXPIRE", "PEXPIRE":
		if len(args) != 2 {
			return command, args
		}
		n, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return command, args
		}
		unit := time.Second
		if command == "PEXPIRE" {
			unit = time.Millisecond
		}
		at := time.Now().Add(time.Duration(n) * unit).UnixMilli()
		return "PEXPIREAT", []string{args[0], strconv.FormatInt(at, 10)}

	case "EXPIREAT":
		if len(args) != 2 {
			return command, args
		}
		sec, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return command, args
		}
		return "PEXPIREAT", []string{args[0], strconv.FormatInt(sec*1000, 10)}

	case "GETEX":
		// GETEX 的 EX/PX 同样是相对时间，重写为 PXAT；PERSIST/EXAT/PXAT 原样
		if len(args) >= 3 {
			switch strings.ToUpper(args[1]) {
			case "EX", "PX":
				n, err := strconv.ParseInt(args[2], 10, 64)
				if err != nil {
					return command, args
				}
				unit := time.Second
				if strings.ToUpper(args[1]) == "PX" {
					unit = time.Millisecond
				}
				at := time.Now().Add(time.Duration(n) * unit).UnixMilli()
				return command, []string{args[0], "PXAT", strconv.FormatInt(at, 10)}
			}
		}
		return command, args

	case "SETEX", "PSETEX":
		if len(args) != 3 {
			return command, args
		}
		n, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || n <= 0 {
			return command, args
		}
		unit := time.Second
		if command == "PSETEX" {
			unit = time.Millisecond
		}
		expireAt := time.Now().Add(time.Duration(n) * unit).UnixMilli()
		return "SET", []string{args[0], args[2], "PXAT", strconv.FormatInt(expireAt, 10)}
	}
	return command, args
}

// Server Redis 协议服务器
type Server struct {
	addr        string
	manager     *TenantManager
	pubSub      *PubSubManager
	redisServer *redcon.Server
	aof         atomic.Pointer[logTarget]

	// 已从 redcon 读循环接管的订阅连接。redcon.Server.Close() 管不到它们，
	// 必须由这里在停机时逐个关闭。
	subsMu sync.Mutex
	subs   map[*subscriber]struct{}

	// shutdown 在停机时关闭，用于唤醒所有被阻塞的客户端
	shutdown chan struct{}
	stopOnce sync.Once
}

// NewServer 创建新的 Redis 服务器
func NewServer(addr string, manager *TenantManager) *Server {
	return &Server{
		addr:     addr,
		manager:  manager,
		pubSub:   NewPubSubManager(),
		subs:     make(map[*subscriber]struct{}),
		shutdown: make(chan struct{}),
	}
}

// detachForSubscribe 把连接从 redcon 的读循环里接管过来，交给订阅循环处理。
// 返回 true 表示已接管，pending 这条命令将由订阅循环执行。
func (s *Server) detachForSubscribe(conn redcon.Conn, pending redcon.Command) bool {
	dc := conn.Detach()
	if dc == nil {
		return false
	}
	c := getConnCtx(conn)
	sub := newSubscriber(dc, conn, c.instanceID, c.proto == 3)
	c.sub = sub

	s.subsMu.Lock()
	s.subs[sub] = struct{}{}
	s.subsMu.Unlock()

	go sub.writeLoop()
	go s.runSubscriberLoop(sub, pending)
	return true
}

// runSubscriberLoop 是被接管连接的命令循环，取代 redcon 的读循环。
//
// 每条命令的响应先写进 bufferConn 攒成完整的一帧，再整帧投递到 outbox，
// 由 writeLoop 串行落到 socket，因此命令回复与推送消息不会互相撕裂。
func (s *Server) runSubscriberLoop(sub *subscriber, pending redcon.Command) {
	defer s.releaseSubscriber(sub)

	cmd := pending
	for {
		out := &bufferConn{base: sub.dc}
		s.dispatch(out, cmd)

		if frame := out.take(); len(frame) > 0 {
			if !sub.enqueue(frame) {
				return
			}
		}
		if out.closed {
			// QUIT：等回复真正写出去再断开
			sub.drainAndClose()
			return
		}

		var err error
		cmd, err = sub.dc.ReadCommand()
		if err != nil {
			return
		}
	}
}

// releaseSubscriber 在订阅循环退出时清理订阅关系与连接上下文。
func (s *Server) releaseSubscriber(sub *subscriber) {
	s.pubSub.RemoveSubscriber(sub)

	s.subsMu.Lock()
	delete(s.subs, sub)
	s.subsMu.Unlock()

	s.releaseWatches(getConnCtx(sub.origConn))
	// connCtxs 的 key 是原始连接对象，不能用 detached 后的包装对象
	removeConnCtxEntry(sub.origConn)
	sub.shutdown()
}

// SetAOF 设置 AOF 追加日志。
func (s *Server) SetAOF(aof AOFLogger) {
	if aof == nil {
		s.aof.Store(nil)
		return
	}
	s.aof.Store(&logTarget{AOFLogger: aof})
}

// ActivateAOF 仅在从库完成持久化准备后、解除只读之前调用。
func (s *Server) ActivateAOF(aof AOFLogger) { s.SetAOF(aof) }

// Start 启动服务器
func (s *Server) Start() error {
	s.redisServer = redcon.NewServer(s.addr, s.handleCommand, s.acceptConnection, s.closeConnection)
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen for Redis on %s: %w", s.addr, err)
	}
	logger.Info("Redis server listening", "addr", ln.Addr().String())
	return s.redisServer.Serve(streamListener{ln})
}

// Stop 停止服务器
func (s *Server) Stop() error {
	// 先唤醒阻塞中的客户端，否则它们会一直等到各自的超时
	s.stopOnce.Do(func() { close(s.shutdown) })

	s.subsMu.Lock()
	for sub := range s.subs {
		sub.shutdown()
	}
	s.subsMu.Unlock()

	if s.redisServer != nil {
		return s.redisServer.Close()
	}
	return nil
}

// handleCommand 是 redcon 读循环的入口。
// 被接管的订阅连接不走这里，而是由 runSubscriberLoop 直接调用 dispatch。
func (s *Server) handleCommand(conn redcon.Conn, cmd redcon.Command) {
	s.dispatch(conn, cmd)
}

// transientString 把 redcon 当前读缓冲中的参数借成只读字符串。
//
// 只能用于本次 dispatch 内立即消费、绝不会保存参数的命令。redcon 在同一连接
// 上串行调用 handler，且下一轮网络读取发生在 handler 返回之后，因此 GET 的
// 查表期间底层字节稳定。写命令、事务入队和 AOF 路径仍必须复制。
func transientString(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(raw), len(raw))
}

// touchAccessed 更新命令涉及的 key 的最近访问时间。
//
// 只有 LRU 类策略才需要这份数据，其余策略下这里止步于一次原子加载——
// 默认的 noeviction 不会为此付出任何代价。
// 切换到 LRU 策略后，此前未记录的访问时间会在第一轮淘汰后自行收敛。
func (s *Server) touchAccessed(tenant *TenantStore, db *RedisDB, spec commandSpec, args []string) {
	if !tenant.maintainLRU() {
		return
	}
	keys := spec.accessedKeys(args)
	if len(keys) == 0 {
		return
	}
	tenant.mu.Lock()
	defer tenant.mu.Unlock()
	for _, key := range keys {
		db.touchLRUUnsafe(key)
	}
}

// logAOFFailure 统一记录 AOF 追加失败。
func logAOFFailure(instanceID, command string, err error) {
	logger.Error("failed to append AOF", "error", err, "instance_id", instanceID, "command", command)
}

// handleTransaction 分派事务控制指令。
func (s *Server) handleTransaction(conn redcon.Conn, tenant *TenantStore, command string, args []string) {
	tx := txStateFor(conn)
	switch command {
	case "MULTI":
		s.cmdMulti(conn, tx)
	case "EXEC":
		s.cmdExec(conn, tenant, tx)
	case "DISCARD":
		s.cmdDiscard(conn, tenant, tx)
	case "WATCH":
		s.cmdWatch(conn, tenant, tx, getSelectedDB(conn), args)
	case "UNWATCH":
		s.cmdUnwatch(conn, tenant, tx)
	}
}

// dispatch 解析并执行一条命令
func (s *Server) dispatch(conn redcon.Conn, cmd redcon.Command) {
	cctx := getConnCtx(conn)
	var tenant *TenantStore
	if cctx.authenticated {
		tenant, _ = s.manager.GetTenant(cctx.instanceID)
	}
	var command string
	if len(cmd.Args) > 0 {
		var known bool
		command, known = canonicalCommand(cmd.Args[0])
		if !known {
			command = strings.ToUpper(string(cmd.Args[0]))
		}
	}
	// 订阅接管会再次分派原始帧，须在借用连接的计数器和参数缓冲前完成。
	if tenant != nil && cctx.sub == nil && (command == "SUBSCRIBE" || command == "PSUBSCRIBE") && s.detachForSubscribe(conn, cmd) {
		return
	}
	s.manager.requests.receive()
	if tenant != nil {
		tenant.requests.receive()
	}
	cctx.outcome = requestConn{Conn: conn}
	defer cctx.outcome.finish(&s.manager.requests, tenant)
	conn = &cctx.outcome
	if len(cmd.Args) == 0 {
		conn.WriteError("ERR empty command")
		return
	}
	// HELLO 由处理器按新版本包装，重复协商时不能让 resp3.Conn 指向自身。
	if cctx.proto == 3 && command != "HELLO" {
		cctx.resp3.Conn = conn
		conn = &cctx.resp3
	}
	// 参数切片按连接复用。先清掉上一条命令的残留引用——否则 scratch 会把
	// 早已无用的字符串一直钉在内存里。redcon 的 Args 指向会被复用的读缓冲，
	// 会进入事务/AOF/值存储的参数必须复制。GET 的全部参数和普通 SET 的 key
	// 只在本次 dispatch 内消费，可以借用；SET 新 key 在 applySet 入 map 前复制。
	buf := cctx.argsBuf
	if cap(buf) > 256 {
		buf = nil // 偶发的超大 MSET 不该让这条连接永久占着大缓冲
	}
	for i := range buf {
		buf[i] = ""
	}
	args := buf[:0]
	borrowReadArgs := command == "GET" && (cctx.tx == nil || !cctx.tx.inMulti)
	borrowSetKey := command == "SET" && (cctx.tx == nil || !cctx.tx.inMulti)
	for i, a := range cmd.Args[1:] {
		if borrowReadArgs || (borrowSetKey && i == 0) {
			args = append(args, transientString(a))
		} else {
			args = append(args, string(a))
		}
	}
	cctx.argsBuf = args

	// 认证前可用的命令。这里的限速只针对「尚未认证」的连接，用于抵挡暴力破解和
	// 空连接洪水；已认证心跳计入请求统计，不消耗数据命令的配额。
	switch command {
	case "AUTH":
		// AUTH 永远参与限速：它是唯一能被用来猜密码的命令
		if globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
		s.cmdAuth(conn, args)
		return
	case "PING", "QUIT", "SELECT", "HELLO":
		if (command == "PING" || command == "SELECT") && cctx.tx != nil && cctx.tx.inMulti {
			break // 和数据命令一起入队，DISCARD 不应切换当前库。
		}
		if !cctx.authenticated && globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
		switch command {
		case "PING":
			s.cmdPing(conn, args)
		case "HELLO":
			// 认证前也要能协商协议版本，与 Redis 一致
			s.cmdHello(conn, args)
		case "QUIT":
			conn.WriteString("OK")
			conn.Close()
		case "SELECT":
			s.cmdSelect(conn, args)
		}
		return
	}

	// 订阅模式下仅允许 Pub/Sub 相关命令
	if cctx.subscribed {
		switch command {
		case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT":
			// 允许
		default:
			conn.WriteError("ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT allowed in this context")
			return
		}
	}

	// 其他命令需要认证
	if !cctx.authenticated {
		conn.WriteError("NOAUTH Authentication required.")
		return
	}

	if tenant == nil {
		conn.WriteError("ERR tenant not found")
		return
	}
	// 命令元信息只查一次，后面全部走局部变量。
	spec, hasSpec := lookupCommand(command)
	dbIndex := cctx.selectedDB
	if dbIndex < 0 || dbIndex >= NumDBs {
		dbIndex = 0
	}

	// 事务控制指令自成一路：它们不进队列，也不受事务屏障约束
	if isTransactionCommand(command) {
		if err := tenant.CheckQPS(); err != nil {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
		s.handleTransaction(conn, tenant, command, args)
		return
	}

	// MULTI 期间：命令只入队，不执行
	if tx := cctx.tx; tx != nil && tx.inMulti {
		if err := tenant.CheckQPS(); err != nil {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
		s.queueCommand(conn, tx, command, args)
		return
	}

	// 阻塞命令自行管理锁：等待期间必须把事务屏障读锁放掉，
	// 否则一个 BLPOP 就能把该租户的所有 EXEC 卡到超时。
	// 它们的 AOF 记录也由自己改写成非阻塞形式后追加。
	// XREAD 是纯读，XREADGROUP 沿用通用日志的确定性效果，因此不放入
	// isBlockingCommand（它还用于排除自行改写成其他命令的列表弹出）。
	streamRead := command == "XREAD" || command == "XREADGROUP"
	if streamRead || isBlockingCommand(command) {
		write := spec.isWriteWith(args)
		if write && ReplicaMode.Load() {
			conn.WriteError(errReplicaReadOnly)
			return
		}
		if err := tenant.CheckQPS(); err != nil {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
		if write {
			if err := tenant.CheckTPS(); err != nil {
				rejectLimited(conn, "ERR tps limit exceeded")
				return
			}
		}
		if streamRead {
			s.readStreams(conn, tenant, dbIndex, args, command == "XREADGROUP")
			return
		}
		s.routeCommand(conn, tenant, tenant.GetDB(dbIndex), command, args)
		return
	}

	// 脚本自行管理锁：一次 EVAL 内的多条命令必须整体原子，因此要像 EXEC
	// 一样持屏障写锁，而不是普通命令的读锁。走到下面的通用路径再取读锁，
	// 之后在脚本里升级成写锁就是自死锁（RWMutex 不可重入）。
	if isScriptCommand(command) {
		s.handleScriptCommand(conn, cctx, tenant, dbIndex, command, args)
		return
	}

	// 事务屏障读锁：与 EXEC 的写锁互斥，保证事务内的命令之间不会插入其他连接
	// 的命令。无竞争时开销实测低于测量噪声（< 5%）。
	txShard := tenant.txMu.RLock(cctx.id)
	defer tenant.txMu.RUnlock(txShard)

	// 检查 QPS（SUBSCRIBE 类命令跳过，避免阻塞订阅模式）
	if command != "SUBSCRIBE" && command != "UNSUBSCRIBE" && command != "PSUBSCRIBE" && command != "PUNSUBSCRIBE" {
		if err := tenant.CheckQPS(); err != nil {
			rejectLimited(conn, "ERR rate limit exceeded")
			return
		}
	}

	// 写命令需检查 TPS
	isWrite := hasSpec && spec.isWriteWith(args)
	if isWrite && ReplicaMode.Load() {
		// 从节点只读；复制流的应用走 routeCommand，不经过这里
		conn.WriteError(errReplicaReadOnly)
		return
	}
	if isWrite {
		if err := tenant.CheckTPS(); err != nil {
			rejectLimited(conn, "ERR tps limit exceeded")
			return
		}
	}

	// 路由到具体命令
	db := tenant.GetDB(dbIndex)
	// trackingConn 从连接上下文复用：dispatch 串行于单条连接，
	// 每条命令重置字段即可，省一次堆分配
	tracked := &cctx.tracked
	tracked.Conn = conn
	tracked.hadError = false
	tracked.effCmd, tracked.effArgs = "", nil
	if isWrite && command != "PUBLISH" {
		s.withWriteReply(conn, tenant, func(reply redcon.Conn) {
			tracked.Conn = reply
			s.routeCommand(tracked, tenant, db, command, args)
			if !tracked.hadError && tenant.StorageError() == nil {
				tenant.watch.touchWrite(dbIndex, spec, args, tracked.effCmd, tracked.effArgs)
				s.touchAccessed(tenant, db, spec, args)
				s.stageWrite(tenant, dbIndex, command, args, tracked.effCmd, tracked.effArgs)
			}
		})
		tracked.Conn, tracked.effArgs = nil, nil
		return
	}
	s.routeCommand(tracked, tenant, db, command, args)
	if !tracked.hadError && hasSpec {
		s.touchAccessed(tenant, db, spec, args)
	}
}

// handleScriptCommand 是 EVAL/EVALSHA/SCRIPT 的入口。
//
// 它替脚本把锁一次性拿齐——屏障写锁保证脚本整体原子，AOF 顺序锁保证脚本
// 产生的那串写在 AOF 里连续出现。脚本内部的 redis.call 因此不能再加任何
// 一把，这也是 execScriptCommand 直接调 routeCommand 的原因。
func (s *Server) handleScriptCommand(conn redcon.Conn, cctx *connCtx, tenant *TenantStore, dbIndex int, command string, args []string) {
	if err := tenant.CheckQPS(); err != nil {
		rejectLimited(conn, "ERR rate limit exceeded")
		return
	}

	// SCRIPT 子命令只动脚本缓存，不碰数据，不需要屏障
	if command == "SCRIPT" {
		s.cmdScript(conn, tenant, args)
		return
	}

	readOnly := command == "EVAL_RO" || command == "EVALSHA_RO"
	if !readOnly {
		if ReplicaMode.Load() {
			conn.WriteError(errReplicaReadOnly)
			return
		}
		if err := tenant.CheckTPS(); err != nil {
			rejectLimited(conn, "ERR tps limit exceeded")
			return
		}
	}

	tenant.txMu.Lock()
	defer tenant.txMu.Unlock()
	db := tenant.GetDB(dbIndex)
	if readOnly {
		s.routeCommand(conn, tenant, db, command, args)
		return
	}
	s.withWriteReply(conn, tenant, func(reply redcon.Conn) {
		s.routeCommand(reply, tenant, db, command, args)
	})
}

// routeCommand 路由命令到具体实现
func (s *Server) routeCommand(conn redcon.Conn, tenant *TenantStore, db *RedisDB, command string, args []string) {
	switch command {
	// 连接命令
	case "PING":
		s.cmdPing(conn, args)
	case "QUIT":
		conn.WriteString("OK")
		conn.Close()
	case "SELECT":
		s.cmdSelect(conn, args)

	// 字符串命令
	case "GET":
		s.cmdGet(conn, tenant, db, args)
	case "SET":
		s.cmdSet(conn, tenant, db, args)
	case "SETNX":
		s.cmdSetNX(conn, tenant, db, args)
	case "SETEX":
		s.cmdSetEX(conn, tenant, db, args, time.Second, "SETEX")
	case "PSETEX":
		s.cmdSetEX(conn, tenant, db, args, time.Millisecond, "PSETEX")
	case "GETSET":
		s.cmdGetSet(conn, tenant, db, args)
	case "APPEND":
		s.cmdAppend(conn, tenant, db, args)
	case "STRLEN":
		s.cmdStrLen(conn, db, args)
	case "GETRANGE":
		s.cmdGetRange(conn, db, args)
	case "SETRANGE":
		s.cmdSetRange(conn, tenant, db, args)
	case "GETDEL":
		s.cmdGetDel(conn, tenant, db, args)
	case "GETEX":
		s.cmdGetEx(conn, tenant, db, args)
	case "INCRBYFLOAT":
		s.cmdIncrByFloat(conn, tenant, db, args)
	case "MSETNX":
		s.cmdMSetNX(conn, tenant, db, args)
	case "DEL":
		s.cmdDel(conn, db, args)
	case "INCR":
		s.cmdIncr(conn, tenant, db, args)
	case "INCRBY":
		s.cmdIncrBy(conn, tenant, db, args)
	case "DECR":
		s.cmdDecr(conn, tenant, db, args)
	case "DECRBY":
		s.cmdDecrBy(conn, tenant, db, args)
	case "MGET":
		s.cmdMGet(conn, db, args)
	case "MSET":
		s.cmdMSet(conn, tenant, db, args)

	// 键命令
	case "EXISTS":
		s.cmdExists(conn, db, args)
	case "EXPIRE":
		s.cmdExpire(conn, db, args)
	case "PEXPIRE":
		s.cmdPExpire(conn, db, args)
	case "EXPIREAT":
		s.cmdExpireAt(conn, db, args)
	case "PEXPIREAT":
		s.cmdPExpireAt(conn, db, args)
	case "EXPIRETIME":
		s.cmdExpireTime(conn, db, args)
	case "PEXPIRETIME":
		s.cmdPExpireTime(conn, db, args)
	case "PERSIST":
		s.cmdPersist(conn, db, args)
	case "RENAME":
		s.cmdRename(conn, tenant, db, args)
	case "RENAMENX":
		s.cmdRenameNX(conn, tenant, db, args)
	case "COPY":
		s.cmdCopy(conn, tenant, db, args)
	case "UNLINK":
		s.cmdDel(conn, db, args)
	case "TOUCH":
		s.cmdTouch(conn, tenant, db, args)
	case "RANDOMKEY":
		s.cmdRandomKey(conn, db, args)
	case "FLUSHDB":
		s.cmdFlushDB(conn, tenant, db, args)
	case "FLUSHALL":
		s.cmdFlushAll(conn, tenant, args)
	case "TTL":
		s.cmdTTL(conn, db, args)
	case "PTTL":
		s.cmdPTTL(conn, db, args)
	case "KEYS":
		s.cmdKeys(conn, db, args)
	case "SCAN":
		s.cmdScan(conn, db, args)
	case "TYPE":
		s.cmdType(conn, db, args)

	// 哈希命令
	case "HGET":
		s.cmdHGet(conn, db, args)
	case "HSET":
		s.cmdHSet(conn, tenant, db, args)
	case "HGETALL":
		s.cmdHGetAll(conn, db, args)
	case "HDEL":
		s.cmdHDel(conn, tenant, db, args)
	case "HINCRBY":
		s.cmdHIncrBy(conn, tenant, db, args)
	case "HMGET":
		s.cmdHMGet(conn, db, args)
	case "HMSET":
		s.cmdHMSet(conn, tenant, db, args)
	case "HLEN":
		s.cmdHLen(conn, db, args)
	case "HKEYS":
		s.cmdHKeys(conn, db, args)
	case "HVALS":
		s.cmdHVals(conn, db, args)
	case "HEXISTS":
		s.cmdHExists(conn, db, args)
	case "HSETNX":
		s.cmdHSetNX(conn, tenant, db, args)
	case "HINCRBYFLOAT":
		s.cmdHIncrByFloat(conn, tenant, db, args)
	case "HRANDFIELD":
		s.cmdHRandField(conn, db, args)
	case "HSCAN":
		s.cmdHScan(conn, db, args)

	// 列表命令
	case "LPUSH":
		s.cmdLPush(conn, tenant, db, args)
	case "RPUSH":
		s.cmdRPush(conn, tenant, db, args)
	case "LPOP":
		s.cmdLPop(conn, tenant, db, args)
	case "RPOP":
		s.cmdRPop(conn, tenant, db, args)
	case "LRANGE":
		s.cmdLRange(conn, db, args)
	case "LLEN":
		s.cmdLLen(conn, db, args)
	case "LINDEX":
		s.cmdLIndex(conn, db, args)
	case "LSET":
		s.cmdLSet(conn, tenant, db, args)
	case "LTRIM":
		s.cmdLTrim(conn, tenant, db, args)
	case "LREM":
		s.cmdLRem(conn, tenant, db, args)
	case "LINSERT":
		s.cmdLInsert(conn, tenant, db, args)
	case "LPOS":
		s.cmdLPos(conn, db, args)
	case "RPOPLPUSH":
		s.cmdRPopLPush(conn, tenant, db, args)
	case "LMOVE":
		s.cmdLMove(conn, tenant, db, args)
	case "BLPOP":
		s.cmdBLPop(conn, tenant, db, args)
	case "BRPOP":
		s.cmdBRPop(conn, tenant, db, args)
	case "BLMOVE":
		s.cmdBLMove(conn, tenant, db, args)
	case "BRPOPLPUSH":
		s.cmdBRPopLPush(conn, tenant, db, args)

	// 集合命令
	case "SADD":
		s.cmdSAdd(conn, tenant, db, args)
	case "SREM":
		s.cmdSRem(conn, tenant, db, args)
	case "SMEMBERS":
		s.cmdSMembers(conn, db, args)
	case "SISMEMBER":
		s.cmdSIsMember(conn, db, args)
	case "SCARD":
		s.cmdSCard(conn, db, args)
	case "SINTER":
		s.cmdSetAlgebra(conn, db, 0, "SINTER", args)
	case "SUNION":
		s.cmdSetAlgebra(conn, db, 1, "SUNION", args)
	case "SDIFF":
		s.cmdSetAlgebra(conn, db, 2, "SDIFF", args)
	case "SINTERSTORE":
		s.cmdSetAlgebraStore(conn, tenant, db, 0, "SINTERSTORE", args)
	case "SUNIONSTORE":
		s.cmdSetAlgebraStore(conn, tenant, db, 1, "SUNIONSTORE", args)
	case "SDIFFSTORE":
		s.cmdSetAlgebraStore(conn, tenant, db, 2, "SDIFFSTORE", args)
	case "SPOP":
		s.cmdSPop(conn, tenant, db, args)
	case "SRANDMEMBER":
		s.cmdSRandMember(conn, db, args)
	case "SMOVE":
		s.cmdSMove(conn, tenant, db, args)
	case "SMISMEMBER":
		s.cmdSMIsMember(conn, db, args)
	case "SSCAN":
		s.cmdSScan(conn, db, args)

	// 有序集合命令
	case "ZADD":
		s.cmdZAdd(conn, tenant, db, args)
	case "ZRANGE":
		s.cmdZRange(conn, db, args)
	case "ZREVRANGE":
		s.cmdZRevRange(conn, db, args)
	case "ZRANGEBYSCORE":
		s.cmdZRangeByScore(conn, db, args)
	case "ZREVRANGEBYSCORE":
		s.cmdZRevRangeByScore(conn, db, args)
	case "ZREM":
		s.cmdZRem(conn, tenant, db, args)
	case "ZCARD":
		s.cmdZCard(conn, db, args)
	case "ZSCORE":
		s.cmdZScore(conn, db, args)
	case "ZCOUNT":
		s.cmdZCount(conn, db, args)
	case "ZRANK":
		s.cmdZRank(conn, db, args)
	case "ZREVRANK":
		s.cmdZRevRank(conn, db, args)
	case "ZINCRBY":
		s.cmdZIncrBy(conn, tenant, db, args)
	case "ZPOPMIN":
		s.cmdZPop(conn, tenant, db, false, "ZPOPMIN", args)
	case "ZPOPMAX":
		s.cmdZPop(conn, tenant, db, true, "ZPOPMAX", args)
	case "ZREMRANGEBYRANK":
		s.cmdZRemRangeByRank(conn, tenant, db, args)
	case "ZREMRANGEBYSCORE":
		s.cmdZRemRangeByScore(conn, tenant, db, args)
	case "ZMSCORE":
		s.cmdZMScore(conn, db, args)
	case "ZRANDMEMBER":
		s.cmdZRandMember(conn, db, args)
	case "ZSCAN":
		s.cmdZScan(conn, db, args)

	// Stream 命令
	case "XADD":
		s.cmdXAdd(conn, tenant, db, args)
	case "XRANGE":
		s.cmdXRange(conn, db, args, false)
	case "XREVRANGE":
		s.cmdXRange(conn, db, args, true)
	case "XLEN":
		s.cmdXLen(conn, db, args)
	case "XREAD":
		s.cmdXRead(conn, db, args)
	case "XDEL":
		s.cmdXDel(conn, tenant, db, args)
	case "XTRIM":
		s.cmdXTrim(conn, tenant, db, args)
	case "XSETID":
		s.cmdXSetID(conn, tenant, db, args)

	// Stream 消费组
	case "XGROUP":
		s.cmdXGroup(conn, tenant, db, args)
	case "XREADGROUP":
		s.cmdXReadGroup(conn, tenant, db, args)
	case "XACK":
		s.cmdXAck(conn, tenant, db, args)
	case "XPENDING":
		s.cmdXPending(conn, db, args)
	case "XCLAIM":
		s.cmdXClaim(conn, tenant, db, args)
	case "XAUTOCLAIM":
		s.cmdXAutoClaim(conn, tenant, db, args)
	case "XINFO":
		s.cmdXInfo(conn, db, args)

	// Pub/Sub 命令
	case "SUBSCRIBE":
		s.cmdSubscribe(conn, tenant, args)
	case "UNSUBSCRIBE":
		s.cmdUnsubscribe(conn, tenant, args)
	case "PSUBSCRIBE":
		s.cmdPSubscribe(conn, tenant, args)
	case "PUNSUBSCRIBE":
		s.cmdPUnsubscribe(conn, tenant, args)
	case "PUBLISH":
		s.cmdPublish(conn, tenant, args)
	case "PUBSUB":
		s.cmdPubsub(conn, tenant, args)

	// 位图
	case "SETBIT":
		s.cmdSetBit(conn, tenant, db, args)
	case "GETBIT":
		s.cmdGetBit(conn, db, args)
	case "BITCOUNT":
		s.cmdBitCount(conn, db, args)
	case "BITPOS":
		s.cmdBitPos(conn, db, args)
	case "BITOP":
		s.cmdBitOp(conn, tenant, db, args)

	// HyperLogLog
	case "PFADD":
		s.cmdPFAdd(conn, tenant, db, args)
	case "PFCOUNT":
		s.cmdPFCount(conn, db, args)
	case "PFMERGE":
		s.cmdPFMerge(conn, tenant, db, args)

	// 内省命令
	case "ECHO":
		s.cmdEcho(conn, args)
	case "CLIENT":
		s.cmdClient(conn, args)
	case "CONFIG":
		s.cmdConfig(conn, tenant, args)
	case "COMMAND":
		s.cmdCommand(conn, args)
	case "ROLE":
		s.cmdRole(conn, args)

	// 服务器命令
	case "INFO":
		s.cmdInfo(conn, tenant, args)
	case "DBSIZE":
		s.cmdDBSize(conn, db, args)
	case "TIME":
		s.cmdTime(conn, args)

	// 有序集合的字典序范围与集合运算
	case "ZRANGEBYLEX":
		s.cmdZRangeByLex(conn, db, args, false)
	case "ZREVRANGEBYLEX":
		s.cmdZRangeByLex(conn, db, args, true)
	case "ZLEXCOUNT":
		s.cmdZLexCount(conn, db, args)
	case "ZREMRANGEBYLEX":
		s.cmdZRemRangeByLex(conn, tenant, db, args)
	case "ZUNION":
		s.cmdZSetOp(conn, db, zsetOpUnion, "ZUNION", args)
	case "ZINTER":
		s.cmdZSetOp(conn, db, zsetOpInter, "ZINTER", args)
	case "ZDIFF":
		s.cmdZSetOp(conn, db, zsetOpDiff, "ZDIFF", args)
	case "ZINTERCARD":
		s.cmdZInterCard(conn, db, args)
	case "ZUNIONSTORE":
		s.cmdZSetOpStore(conn, tenant, db, zsetOpUnion, "ZUNIONSTORE", args)
	case "ZINTERSTORE":
		s.cmdZSetOpStore(conn, tenant, db, zsetOpInter, "ZINTERSTORE", args)
	case "ZDIFFSTORE":
		s.cmdZSetOpStore(conn, tenant, db, zsetOpDiff, "ZDIFFSTORE", args)
	case "ZRANGESTORE":
		s.cmdZRangeStore(conn, tenant, db, args)

	// 位域与最长公共子序列
	case "BITFIELD":
		s.cmdBitField(conn, tenant, db, args, false)
	case "BITFIELD_RO":
		s.cmdBitField(conn, tenant, db, args, true)
	case "LCS":
		s.cmdLCS(conn, tenant, db, args)

	// 多键弹出与 zset 阻塞弹出
	case "LMPOP":
		s.cmdMPop(conn, tenant, db, args, false)
	case "ZMPOP":
		s.cmdMPop(conn, tenant, db, args, true)
	case "BLMPOP":
		s.cmdBMPop(conn, tenant, db, args, false)
	case "BZMPOP":
		s.cmdBMPop(conn, tenant, db, args, true)
	case "BZPOPMIN":
		s.cmdBZPop(conn, tenant, db, args, true)
	case "BZPOPMAX":
		s.cmdBZPop(conn, tenant, db, args, false)

	// 补齐的小命令
	case "LPUSHX":
		s.cmdPushX(conn, tenant, db, args, true)
	case "RPUSHX":
		s.cmdPushX(conn, tenant, db, args, false)
	case "HSTRLEN":
		s.cmdHStrLen(conn, db, args)
	case "SUBSTR":
		s.cmdSubstr(conn, db, args)
	case "SINTERCARD":
		s.cmdSInterCard(conn, db, args)
	case "MOVE":
		s.cmdMove(conn, tenant, db, args)

	// 对象内省与转储
	case "OBJECT":
		s.cmdObject(conn, tenant, db, args)
	case "DUMP":
		s.cmdDump(conn, db, args)
	case "RESTORE":
		s.cmdRestore(conn, tenant, db, args)

	// 排序
	case "SORT":
		s.cmdSort(conn, tenant, db, args)
	case "SORT_RO":
		s.cmdSortRO(conn, tenant, db, args)

	// 脚本。正常路径由 dispatch 的脚本分支直接调用，走到这里只有一种情况：
	// EVAL 被排进了 MULTI 队列，此刻 EXEC 已经持有屏障写锁与 AOF 锁。
	case "EVAL":
		s.cmdEval(conn, tenant, db, db.index, args, false)
	case "EVAL_RO":
		s.cmdEval(conn, tenant, db, db.index, args, true)
	case "EVALSHA":
		s.cmdEvalSha(conn, tenant, db, db.index, args, false)
	case "EVALSHA_RO":
		s.cmdEvalSha(conn, tenant, db, db.index, args, true)
	case "SCRIPT":
		s.cmdScript(conn, tenant, args)

	// 地理位置
	case "GEOADD":
		s.cmdGeoAdd(conn, tenant, db, args)
	case "GEOPOS":
		s.cmdGeoPos(conn, db, args)
	case "GEOHASH":
		s.cmdGeoHash(conn, db, args)
	case "GEODIST":
		s.cmdGeoDist(conn, db, args)
	case "GEOSEARCH":
		s.cmdGeoSearch(conn, tenant, db, args)
	case "GEOSEARCHSTORE":
		s.cmdGeoSearchStore(conn, tenant, db, args)
	case "GEORADIUS":
		s.cmdGeoRadius(conn, tenant, db, args, false, false, "GEORADIUS")
	case "GEORADIUS_RO":
		s.cmdGeoRadius(conn, tenant, db, args, false, true, "GEORADIUS_RO")
	case "GEORADIUSBYMEMBER":
		s.cmdGeoRadius(conn, tenant, db, args, true, false, "GEORADIUSBYMEMBER")
	case "GEORADIUSBYMEMBER_RO":
		s.cmdGeoRadius(conn, tenant, db, args, true, true, "GEORADIUSBYMEMBER_RO")

	default:
		conn.WriteError(fmt.Sprintf("ERR unknown command '%s'", command))
	}
}
