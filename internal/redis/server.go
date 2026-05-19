package redis

import (
	"fmt"
	"strings"

	"github.com/tidwall/redcon"

	"qlite-redis/internal/logger"
)

// 写命令（会修改数据，计入 TPS）
var writeCommands = map[string]struct{}{
	"SET": {}, "DEL": {}, "INCR": {}, "INCRBY": {}, "DECR": {}, "DECRBY": {}, "MSET": {},
	"EXPIRE": {},
	"HSET":   {}, "HDEL": {}, "HINCRBY": {},
	"LPUSH": {}, "RPUSH": {}, "LPOP": {}, "RPOP": {},
	"SADD": {}, "SREM": {},
	"ZADD": {}, "ZREM": {},
	"XADD":    {},
	"PUBLISH": {},
}

func isWriteCommand(cmd string) bool {
	_, ok := writeCommands[cmd]
	return ok
}

func isPersistentWriteCommand(cmd string) bool {
	return isWriteCommand(cmd) && cmd != "PUBLISH"
}

// Server Redis 协议服务器
type Server struct {
	addr        string
	manager     *TenantManager
	pubSub      *PubSubManager
	redisServer *redcon.Server
	aof         AOFLogger
}

// NewServer 创建新的 Redis 服务器
func NewServer(addr string, manager *TenantManager) *Server {
	return &Server{
		addr:    addr,
		manager: manager,
		pubSub:  NewPubSubManager(),
	}
}

// SetAOF 设置 AOF 追加日志。
func (s *Server) SetAOF(aof AOFLogger) {
	s.aof = aof
}

// Start 启动服务器
func (s *Server) Start() error {
	s.redisServer = redcon.NewServer(s.addr,
		s.handleCommand,
		func(conn redcon.Conn) bool {
			// 单 IP 连接数限制
			if !globalGuard.CanAcceptConnection(conn.RemoteAddr()) {
				logger.Warn("connection rejected: too many per IP", "remote", conn.RemoteAddr())
				return false
			}
			// 连接建立时初始化上下文
			setConnCtx(conn, &connCtx{authenticated: false, remoteAddr: conn.RemoteAddr()})
			// 不发送欢迎语，否则会破坏 RESP 协议（客户端会将欢迎语误认为第一条命令的响应）
			return true
		},
		func(conn redcon.Conn, err error) {
			c := getConnCtx(conn)
			s.pubSub.RemoveConn(conn, c.instanceID)
			removeConnCtx(conn) // 移除后 connCtxs 计数自动减少，无需手动减
		},
	)

	logger.Info("Redis server listening", "addr", s.addr)
	return s.redisServer.ListenAndServe()
}

// Stop 停止服务器
func (s *Server) Stop() error {
	if s.redisServer != nil {
		return s.redisServer.Close()
	}
	return nil
}

// handleCommand 处理命令
func (s *Server) handleCommand(conn redcon.Conn, cmd redcon.Command) {
	c := getConnCtx(conn)
	c.responseMu.Lock()
	defer c.responseMu.Unlock()

	args := make([]string, len(cmd.Args))
	for i, arg := range cmd.Args {
		args[i] = string(arg)
	}

	if len(args) == 0 {
		conn.WriteError("ERR empty command")
		return
	}

	command := strings.ToUpper(args[0])
	args = args[1:]

	// 允许未认证的命令（仅对 PING/AUTH/QUIT 限速，防洪水攻击）
	switch command {
	case "AUTH":
		if globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			conn.WriteError("ERR rate limit exceeded")
			return
		}
		s.cmdAuth(conn, args)
		return
	case "PING":
		if globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			conn.WriteError("ERR rate limit exceeded")
			return
		}
		s.cmdPing(conn, args)
		return
	case "QUIT":
		if globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			conn.WriteError("ERR rate limit exceeded")
			return
		}
		conn.WriteString("OK")
		conn.Close()
		return
	case "SELECT":
		if globalGuard.CheckUnauthCmdRate(conn.RemoteAddr()) {
			conn.WriteError("ERR rate limit exceeded")
			return
		}
		s.cmdSelect(conn, args)
		return
	}

	// 订阅模式下仅允许 Pub/Sub 相关命令
	if isSubscribed(conn) {
		switch command {
		case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT":
			// 允许
		default:
			conn.WriteError("ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT allowed in this context")
			return
		}
	}

	// 其他命令需要认证
	if !isAuthenticated(conn) {
		conn.WriteError("NOAUTH Authentication required.")
		return
	}

	// 获取租户
	instanceID := getInstanceID(conn)
	tenant, err := s.manager.GetTenant(instanceID)
	if err != nil {
		conn.WriteError("ERR tenant not found")
		return
	}

	// 检查 QPS（SUBSCRIBE 类命令跳过，避免阻塞订阅模式）
	if command != "SUBSCRIBE" && command != "UNSUBSCRIBE" && command != "PSUBSCRIBE" && command != "PUNSUBSCRIBE" {
		if err := tenant.CheckQPS(); err != nil {
			conn.WriteError("ERR rate limit exceeded")
			return
		}
	}

	// 写命令需检查 TPS
	if isWriteCommand(command) {
		if err := tenant.CheckTPS(); err != nil {
			conn.WriteError("ERR tps limit exceeded")
			return
		}
	}

	// 路由到具体命令
	db := tenant.GetDB(getSelectedDB(conn))
	tracked := &trackingConn{Conn: conn}
	if s.aof != nil && isPersistentWriteCommand(command) {
		s.aof.Lock()
		defer s.aof.Unlock()
		s.routeCommand(tracked, tenant, db, command, args)
		if !tracked.hadError {
			if err := s.aof.AppendRedisLocked(instanceID, getSelectedDB(conn), command, args); err != nil {
				logger.Error("failed to append AOF", "error", err, "instance_id", instanceID, "command", command)
			}
		}
		return
	}
	s.routeCommand(tracked, tenant, db, command, args)
	if s.aof != nil && isPersistentWriteCommand(command) && !tracked.hadError {
		if err := s.aof.AppendRedis(instanceID, getSelectedDB(conn), command, args); err != nil {
			logger.Error("failed to append AOF", "error", err, "instance_id", instanceID, "command", command)
		}
	}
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

	// 有序集合命令
	case "ZADD":
		s.cmdZAdd(conn, tenant, db, args)
	case "ZRANGE":
		s.cmdZRange(conn, db, args)
	case "ZREM":
		s.cmdZRem(conn, tenant, db, args)
	case "ZCARD":
		s.cmdZCard(conn, db, args)

	// Stream 命令
	case "XADD":
		s.cmdXAdd(conn, tenant, db, args)
	case "XRANGE":
		s.cmdXRange(conn, db, args)
	case "XLEN":
		s.cmdXLen(conn, db, args)
	case "XREAD":
		s.cmdXRead(conn, db, args)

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

	// 服务器命令
	case "INFO":
		s.cmdInfo(conn, tenant, args)
	case "DBSIZE":
		s.cmdDBSize(conn, db, args)

	default:
		conn.WriteError(fmt.Sprintf("ERR unknown command '%s'", command))
	}
}
