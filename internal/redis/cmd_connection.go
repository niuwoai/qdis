package redis

import (
	"github.com/tidwall/redcon"
)

// cmdAuth 处理 AUTH 命令
func (s *Server) cmdAuth(conn redcon.Conn, args []string) {
	if len(args) < 1 || len(args) > 2 {
		conn.WriteError("ERR wrong number of arguments for 'AUTH' command")
		return
	}

	// AUTH 失败过多则锁定
	if globalGuard.IsAuthLocked(conn.RemoteAddr()) {
		conn.WriteError("ERR too many authentication failures, try again later")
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

	// username 作为 instance_id
	tenant, err := s.manager.GetTenant(username)
	if err != nil {
		globalGuard.RecordAuthFailure(conn.RemoteAddr())
		conn.WriteError("ERR invalid password")
		return
	}

	if !tenant.CheckPassword(password) {
		if globalGuard.RecordAuthFailure(conn.RemoteAddr()) {
			conn.WriteError("ERR too many authentication failures, try again later")
		} else {
			conn.WriteError("ERR invalid password")
		}
		return
	}

	// 认证成功，清除失败记录
	globalGuard.RecordAuthSuccess(conn.RemoteAddr())
	authenticate(conn, username)
	conn.WriteString("OK")
}

// cmdPing 处理 PING 命令
func (s *Server) cmdPing(conn redcon.Conn, args []string) {
	if len(args) > 1 {
		conn.WriteError("ERR wrong number of arguments for 'PING' command")
		return
	}

	if len(args) == 0 {
		conn.WriteString("PONG")
	} else {
		conn.WriteBulkString(args[0])
	}
}
