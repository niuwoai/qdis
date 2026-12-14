package redis

import (
	"net"

	"github.com/tidwall/redcon"
	"qlite-redis/internal/logger"
)

// Serve 使用主进程预先绑定的端口。调用方关闭监听器让 redcon 退出，
// 然后调用 Stop 唤醒阻塞命令并关闭已接管的订阅连接。
func (s *Server) Serve(ln net.Listener) error {
	logger.Info("Redis server listening", "addr", ln.Addr().String())
	return redcon.Serve(streamListener{ln}, s.handleCommand, s.acceptConnection, s.closeConnection)
}

func (s *Server) acceptConnection(conn redcon.Conn) bool {
	if !globalGuard.CanAcceptConnection(conn.RemoteAddr()) {
		logger.Warn("connection rejected: too many per IP", "remote", conn.RemoteAddr())
		return false
	}
	setConnCtx(conn, &connCtx{remoteAddr: conn.RemoteAddr(), id: int(connSeq.Add(1))})
	return true
}

func (s *Server) closeConnection(conn redcon.Conn, _ error) {
	c := getConnCtx(conn)
	if c.sub != nil {
		// 订阅循环接管后由 releaseSubscriber 清理上下文。
		return
	}
	s.releaseWatches(c)
	removeConnCtx(conn)
}
