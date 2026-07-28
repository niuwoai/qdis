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
	subscribed    bool        // 是否处于 Pub/Sub 订阅模式
	remoteAddr    string      // 用于安全模块（连接关闭时减计数）
	selectedDB    int         // 当前选中的数据库 0-15
	responseMu    sync.Mutex  // 确保同一连接上的响应按命令顺序发送（redcon 多线程）
	lastUsed      int64       // 最后使用时间（Unix 纳秒时间戳，用于观测）
	sub           *subscriber // 非 nil 表示连接已被订阅循环接管
	tx            *txState    // 事务状态，首次用到 MULTI/WATCH 时创建
	id            int         // 连接序号，供 CLIENT ID / HELLO 返回
	name          string      // CLIENT SETNAME 设置的名字
	libName       string      // CLIENT SETINFO 上报的客户端库名
	libVer        string      // CLIENT SETINFO 上报的客户端库版本
}

// connSeq 为每条连接分配递增的序号，供 CLIENT ID 与 HELLO 使用。
var connSeq atomic.Int64

// connectionID 返回连接序号。
func connectionID(conn redcon.Conn) int {
	return int(getConnCtx(conn).id)
}

var (
	connCtxs           = make(map[redcon.Conn]*connCtx)
	connMu             sync.RWMutex
	connCleanerStarted int32 // 原子操作标记清理器是否已启动
)

// 启动连接上下文观测器。
// 连接上下文不能按空闲时间删除：长连接可能合法空闲很久，删除会导致下一条命令丢失认证状态。
func startConnCleaner() {
	if !atomic.CompareAndSwapInt32(&connCleanerStarted, 0, 1) {
		return
	}

	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()

		for range ticker.C {
			touchConnStats()
		}
	}()
}

// touchConnStats 保留定时入口，避免未来误把活跃长连接当作垃圾连接删除。
func touchConnStats() {
	connMu.RLock()
	defer connMu.RUnlock()
	_ = len(connCtxs)
}

// getConnCtx 获取连接上下文
func getConnCtx(conn redcon.Conn) *connCtx {
	if c, ok := conn.Context().(*connCtx); ok && c != nil {
		atomic.StoreInt64(&c.lastUsed, time.Now().UnixNano())
		return c
	}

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
	conn.SetContext(c)
	connMu.Lock()
	defer connMu.Unlock()
	connCtxs[conn] = c

	// 确保清理器已启动
	if atomic.LoadInt32(&connCleanerStarted) == 0 {
		startConnCleaner()
	}
}

// removeConnCtx 移除连接上下文。
// 只能由拥有该连接的 goroutine 调用（redcon 的读循环回调），因为它会写 conn 的 context 字段。
func removeConnCtx(conn redcon.Conn) {
	connMu.Lock()
	defer connMu.Unlock()
	conn.SetContext(nil)
	delete(connCtxs, conn)
}

// removeConnCtxEntry 只摘除 connCtxs 里的登记，不动 conn 自身的 context 字段。
//
// 订阅连接被接管后，清理发生在订阅循环所在的 goroutine，而 redcon 的
// closed 回调可能正在另一个 goroutine 上读 conn.Context()。这里不写 context，
// 避免与那次读构成竞争；连接即将销毁，残留的 context 引用会随之被回收。
func removeConnCtxEntry(conn redcon.Conn) {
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

// 以下 setter 直接改写 connCtx 指针指向的结构体即可生效。
// 不要在这里回调 setConnCtx：连接建立时已经登记过一次，重复登记不仅是
// 无谓的全局锁开销，在订阅循环里还会用临时的 bufferConn 做 key 往
// connCtxs 里塞永远不会被回收的条目。

// setSelectedDB 设置当前选中的数据库
func setSelectedDB(conn redcon.Conn, db int) {
	getConnCtx(conn).selectedDB = db
}

// authenticate 认证连接
func authenticate(conn redcon.Conn, instanceID string) {
	c := getConnCtx(conn)
	c.instanceID = instanceID
	c.authenticated = true
}

// setSubscribed 设置订阅模式
func setSubscribed(conn redcon.Conn, v bool) {
	getConnCtx(conn).subscribed = v
}

// getSubscriber 返回接管该连接的订阅者，未接管则为 nil
func getSubscriber(conn redcon.Conn) *subscriber {
	return getConnCtx(conn).sub
}

// isSubscribed 是否处于订阅模式
func isSubscribed(conn redcon.Conn) bool {
	c := getConnCtx(conn)
	return c.subscribed
}
