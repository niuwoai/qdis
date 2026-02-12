package redis

import (
	"fmt"
	"log"
	"strings"

	"github.com/tidwall/redcon"
)

// 写命令（会修改数据，计入 TPS）
var writeCommands = map[string]struct{}{
	"SET": {}, "DEL": {}, "INCR": {}, "INCRBY": {}, "DECR": {}, "DECRBY": {}, "MSET": {},
	"EXPIRE": {},
	"HSET": {}, "HDEL": {}, "HINCRBY": {},
	"LPUSH": {}, "RPUSH": {}, "LPOP": {}, "RPOP": {},
	"SADD": {}, "SREM": {},
	"ZADD": {}, "ZREM": {},
}

func isWriteCommand(cmd string) bool {
	_, ok := writeCommands[cmd]
	return ok
}

// Server Redis 协议服务器
type Server struct {
	addr          string
	manager      *TenantManager
	redisServer   *redcon.Server
}

// NewServer 创建新的 Redis 服务器
func NewServer(addr string, manager *TenantManager) *Server {
	return &Server{
		addr:    addr,
		manager: manager,
	}
}

// Start 启动服务器
func (s *Server) Start() error {
		s.redisServer = redcon.NewServer(s.addr,
		s.handleCommand,
		func(conn redcon.Conn) bool {
			// 单 IP 连接数限制
			if !globalGuard.CanAcceptConnection(conn.RemoteAddr()) {
				return false
			}
			// 连接建立时初始化上下文
			setConnCtx(conn, &connCtx{authenticated: false, remoteAddr: conn.RemoteAddr()})
			// 发送欢迎语（redis-cli 连接后会显示）
			conn.WriteString("Welcome to QLite Redis - https://qlite.cloud (Free MySQL and Redis)")
			return true
		},
		func(conn redcon.Conn, err error) {
			// 连接关闭时减少计数
			if c := getConnCtx(conn); c.remoteAddr != "" {
				globalGuard.OnConnectionClosed(c.remoteAddr)
			}
			removeConnCtx(conn)
		},
	)

	log.Printf("Redis server listening on %s", s.addr)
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

	// 检查 QPS
	if err := tenant.CheckQPS(); err != nil {
		conn.WriteError("ERR rate limit exceeded")
		return
	}

	// 写命令需检查 TPS
	if isWriteCommand(command) {
		if err := tenant.CheckTPS(); err != nil {
			conn.WriteError("ERR tps limit exceeded")
			return
		}
	}

	// 路由到具体命令
	s.routeCommand(conn, tenant, command, args)
}

// routeCommand 路由命令到具体实现
func (s *Server) routeCommand(conn redcon.Conn, tenant *TenantStore, command string, args []string) {
	switch command {
	// 连接命令
	case "PING":
		s.cmdPing(conn, args)
	case "QUIT":
		conn.WriteString("OK")
		conn.Close()

	// 字符串命令
	case "GET":
		s.cmdGet(conn, tenant, args)
	case "SET":
		s.cmdSet(conn, tenant, args)
	case "DEL":
		s.cmdDel(conn, tenant, args)
	case "INCR":
		s.cmdIncr(conn, tenant, args)
	case "INCRBY":
		s.cmdIncrBy(conn, tenant, args)
	case "DECR":
		s.cmdDecr(conn, tenant, args)
	case "DECRBY":
		s.cmdDecrBy(conn, tenant, args)
	case "MGET":
		s.cmdMGet(conn, tenant, args)
	case "MSET":
		s.cmdMSet(conn, tenant, args)

	// 键命令
	case "EXISTS":
		s.cmdExists(conn, tenant, args)
	case "EXPIRE":
		s.cmdExpire(conn, tenant, args)
	case "TTL":
		s.cmdTTL(conn, tenant, args)
	case "PTTL":
		s.cmdPTTL(conn, tenant, args)
	case "KEYS":
		s.cmdKeys(conn, tenant, args)
	case "SCAN":
		s.cmdScan(conn, tenant, args)
	case "TYPE":
		s.cmdType(conn, tenant, args)

	// 哈希命令
	case "HGET":
		s.cmdHGet(conn, tenant, args)
	case "HSET":
		s.cmdHSet(conn, tenant, args)
	case "HGETALL":
		s.cmdHGetAll(conn, tenant, args)
	case "HDEL":
		s.cmdHDel(conn, tenant, args)
	case "HINCRBY":
		s.cmdHIncrBy(conn, tenant, args)

	// 列表命令
	case "LPUSH":
		s.cmdLPush(conn, tenant, args)
	case "RPUSH":
		s.cmdRPush(conn, tenant, args)
	case "LPOP":
		s.cmdLPop(conn, tenant, args)
	case "RPOP":
		s.cmdRPop(conn, tenant, args)
	case "LRANGE":
		s.cmdLRange(conn, tenant, args)
	case "LLEN":
		s.cmdLLen(conn, tenant, args)

	// 集合命令
	case "SADD":
		s.cmdSAdd(conn, tenant, args)
	case "SREM":
		s.cmdSRem(conn, tenant, args)
	case "SMEMBERS":
		s.cmdSMembers(conn, tenant, args)
	case "SISMEMBER":
		s.cmdSIsMember(conn, tenant, args)
	case "SCARD":
		s.cmdSCard(conn, tenant, args)

	// 有序集合命令
	case "ZADD":
		s.cmdZAdd(conn, tenant, args)
	case "ZRANGE":
		s.cmdZRange(conn, tenant, args)
	case "ZREM":
		s.cmdZRem(conn, tenant, args)
	case "ZCARD":
		s.cmdZCard(conn, tenant, args)

	// 服务器命令
	case "INFO":
		s.cmdInfo(conn, tenant, args)
	case "DBSIZE":
		s.cmdDBSize(conn, tenant, args)

	default:
		conn.WriteError(fmt.Sprintf("ERR unknown command '%s'", command))
	}
}
