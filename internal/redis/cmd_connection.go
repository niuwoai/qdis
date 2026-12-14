package redis

import (
	"strconv"

	"github.com/tidwall/redcon"

	"qlite-redis/internal/logger"
)

// cmdAuth 处理 AUTH 命令
func (s *Server) cmdAuth(conn redcon.Conn, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError(errWrongArgs("AUTH"))
		return
	}

	var username, password string
	if len(args) == 1 {
		// AUTH password (旧格式)
		password = args[0]
		username = "default"
	} else {
		// AUTH username password
		username = args[0]
		password = args[1]
	}

	if s.authenticateCredentials(conn, username, password) {
		conn.WriteString("OK")
	}
}

// authenticateCredentials 校验用户名/密码并在成功时认证连接；失败时向 conn
// 写入错误并返回 false。HELLO 的 AUTH 子参数与 AUTH 命令共用同一套校验：
// 必须在写出 HELLO 成功回复之前完成认证，否则 go-redis 等客户端会因 HELLO
// 返回成功而跳过单独 AUTH，导致连接实际未认证、后续命令 NOAUTH。
func (s *Server) authenticateCredentials(conn redcon.Conn, username, password string) bool {
	if globalGuard.IsAuthLocked(conn.RemoteAddr()) {
		logger.Warn("AUTH rejected: IP locked", "remote", conn.RemoteAddr())
		conn.WriteError("ERR too many authentication failures, try again later")
		return false
	}

	tenant, err := s.manager.GetTenant(username)
	if err != nil {
		globalGuard.RecordAuthFailure(conn.RemoteAddr())
		conn.WriteError("ERR invalid password")
		return false
	}

	if !tenant.CheckPassword(password) {
		if globalGuard.RecordAuthFailure(conn.RemoteAddr()) {
			conn.WriteError("ERR too many authentication failures, try again later")
		} else {
			conn.WriteError("ERR invalid password")
		}
		return false
	}

	globalGuard.RecordAuthSuccess(conn.RemoteAddr())
	authenticate(conn, username)
	return true
}

// cmdSelect 处理 SELECT 命令（选择数据库 0-15）
func (s *Server) cmdSelect(conn redcon.Conn, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("SELECT"))
		return
	}
	// 与 Redis 的整数解析保持一致，拒绝前导零、加号和负零。
	dbIndex, err := strconv.Atoi(args[0])
	if err != nil || strconv.Itoa(dbIndex) != args[0] {
		conn.WriteError("ERR invalid DB index")
		return
	}
	if dbIndex < 0 || dbIndex >= NumDBs {
		conn.WriteError("ERR DB index is out of range")
		return
	}
	setSelectedDB(conn, dbIndex)
	conn.WriteString("OK")
}

// cmdPing 处理 PING 命令
func (s *Server) cmdPing(conn redcon.Conn, args []string) {
	if len(args) > 1 {
		conn.WriteError(errWrongArgs("PING"))
		return
	}

	if len(args) == 0 {
		conn.WriteString("PONG")
	} else {
		conn.WriteBulkString(args[0])
	}
}
