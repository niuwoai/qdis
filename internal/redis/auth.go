package redis

import (
	"sync"
	"sync/atomic"
	"time"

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
	lastUsed      int64  // 最后使用时间（Unix 纳秒时间戳，用于清理过期连接）
}

var (
	connCtxs      = make(map[redcon.Conn]*connCtx)
	connMu        sync.RWMutex
	connCleanerStarted int32 // 原子操作标记清理器是否已启动
)

// 启动连接上下文清理器（防止 connCtxs 无限增长）
func startConnCleaner() {
	if !atomic.CompareAndSwapInt32(&connCleanerStarted, 0, 1) {
		return
	}

	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()

		for range ticker.C {
			cleanStaleConns()
		}
	}()
}

// cleanStaleConns 清理过期的连接上下文
func cleanStaleConns() {
	connMu.Lock()
	defer connMu.Unlock()

	now := time.Now().UnixNano()
	var threshold int64 = 30 * 60 * 1000000000 // 30 分钟（纳秒）

	for conn, ctx := range connCtxs {
		// 如果连接超过 30 分钟未使用，检查连接是否仍然有效
		lastUsed := atomic.LoadInt64(&ctx.lastUsed)
		if now-lastUsed > threshold {
			// 尝试检测连接是否已关闭
			// redcon.Conn 没有 IsActive 方法，我们通过其他方式判断
			// 如果连接已关闭，通常会在 disconnect handler 中调用 removeConnCtx
			// 这里作为兜底，清理超过阈值的条目
			delete(connCtxs, conn)
		}
	}
}

// getConnCtx 获取连接上下文
func getConnCtx(conn redcon.Conn) *connCtx {
	connMu.RLock()
	defer connMu.RUnlock()
	if c, ok := connCtxs[conn]; ok {
		// 更新最后使用时间
		atomic.StoreInt64(&c.lastUsed, time.Now().UnixNano())
		return c
	}
	return &connCtx{lastUsed: time.Now().UnixNano()}
}

// setConnCtx 设置连接上下文
func setConnCtx(conn redcon.Conn, c *connCtx) {
	c.lastUsed = time.Now().UnixNano()
	connMu.Lock()
	defer connMu.Unlock()
	connCtxs[conn] = c

	// 确保清理器已启动
	if atomic.LoadInt32(&connCleanerStarted) == 0 {
		startConnCleaner()
	}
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
