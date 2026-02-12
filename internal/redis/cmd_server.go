package redis

import (
	"github.com/tidwall/redcon"
)

// cmdInfo 处理 INFO 命令（简化实现）
func (s *Server) cmdInfo(conn redcon.Conn, tenant *TenantStore, args []string) {
	// 简化实现：只返回基本的 clients 信息
	info := "# Clients\nconnected_clients:1\n"
	conn.WriteBulkString(info)
}

// cmdDBSize 处理 DBSIZE 命令（返回当前 db 的 key 数量）
func (s *Server) cmdDBSize(conn redcon.Conn, db *RedisDB, args []string) {
	if len(args) != 0 {
		conn.WriteError("ERR wrong number of arguments for 'DBSIZE' command")
		return
	}

	conn.WriteInt(db.GetKeyCount())
}
