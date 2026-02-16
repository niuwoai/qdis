package redis

import (
	"sync"

	"github.com/tidwall/redcon"
)

// connCtx 连接上下文，存储每个连接的认证状态
type connCtx struct {
	instanceID    string
	authenticated bool
	subscribed    bool   // 是否处于 Pub/Sub 订阅模式
	remoteAddr    string // 用于安全模块（连接关闭时减计数）
	selectedDB    int    // 当前选中的数据库 0-15
	responseMu    sync.Mutex // 确保同一连接上的响应按命令顺序发送（redcon 多线程）
}

var (
	connCtxs = make(map[redcon.Conn]*connCtx)
	connMu   sync.RWMutex
)

// getConnCtx 获取连接上下文
func getConnCtx(conn redcon.Conn) *connCtx {
	connMu.RLock()
	defer connMu.RUnlock()
	if c, ok := connCtxs[conn]; ok {
		return c
	}
	return &connCtx{}
}

// setConnCtx 设置连接上下文
func setConnCtx(conn redcon.Conn, c *connCtx) {
	connMu.Lock()
	defer connMu.Unlock()
	connCtxs[conn] = c
}

// removeConnCtx 移除连接上下文
func removeConnCtx(conn redcon.Conn) {
	connMu.Lock()
	defer connMu.Unlock()
	delete(connCtxs, conn)
}

// countConnectionsByIP 统计指定 IP 的当前连接数（基于 connCtxs 实时计数，避免手动增减不同步）
func countConnectionsByIP(ip string) int {
	connMu.RLock()
	defer connMu.RUnlock()
	n := 0
	for _, c := range connCtxs {
		if c.remoteAddr != "" && extractIP(c.remoteAddr) == ip {
			n++
		}
	}
	return n
}

// isAuthenticated 检查是否已认证
func isAuthenticated(conn redcon.Conn) bool {
	c := getConnCtx(conn)
	return c.authenticated
}

// getInstanceID 获取实例 ID
func getInstanceID(conn redcon.Conn) string {
	c := getConnCtx(conn)
	return c.instanceID
}

// getSelectedDB 获取当前选中的数据库（0-15）
func getSelectedDB(conn redcon.Conn) int {
	c := getConnCtx(conn)
	if c.selectedDB < 0 || c.selectedDB >= NumDBs {
		return 0
	}
	return c.selectedDB
}

// setSelectedDB 设置当前选中的数据库
func setSelectedDB(conn redcon.Conn, db int) {
	c := getConnCtx(conn)
	c.selectedDB = db
	setConnCtx(conn, c)
}

// authenticate 认证连接
func authenticate(conn redcon.Conn, instanceID string) {
	c := getConnCtx(conn)
	c.instanceID = instanceID
	c.authenticated = true
	setConnCtx(conn, c)
}

// setSubscribed 设置订阅模式
func setSubscribed(conn redcon.Conn, v bool) {
	c := getConnCtx(conn)
	c.subscribed = v
	setConnCtx(conn, c)
}

// isSubscribed 是否处于订阅模式
func isSubscribed(conn redcon.Conn) bool {
	c := getConnCtx(conn)
	return c.subscribed
}
