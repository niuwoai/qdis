package redis

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/tidwall/redcon"
)

// connCtx 连接上下文，存储每个连接的认证状态
type connCtx struct {
	outcome       requestConn
	instanceID    string
	authenticated bool
	subscribed    bool        // 是否处于 Pub/Sub 订阅模式
	remoteAddr    string      // 用于安全模块（连接关闭时减计数）
	selectedDB    int         // 当前选中的数据库 0-15
	sub           *subscriber // 非 nil 表示连接已被订阅循环接管
	tx            *txState    // 事务状态，首次用到 MULTI/WATCH 时创建
	id            int         // 连接序号，供 CLIENT ID / HELLO 返回
	name          string      // CLIENT SETNAME 设置的名字
	libName       string      // CLIENT SETINFO 上报的客户端库名
	libVer        string      // CLIENT SETINFO 上报的客户端库版本

	// 以下两个是 dispatch 的连接级 scratch。复用安全的前提：同一连接的
	// dispatch 串行执行（redcon 读循环与订阅循环都满足），且没有任何
	// 消费方保存 args 切片本身——AOF 与事务入队均克隆（见对应实现）。
	argsBuf []string     // 参数切片缓冲，每条命令开头清残留后复用
	tracked trackingConn // 错误跟踪包装，避免每条命令一次堆分配

	// proto 是 HELLO 协商到的协议版本，0 与 2 都按 RESP2 处理。
	// resp3 是复用的包装器，避免每条命令为它分配一次。
	proto int
	resp3 resp3Conn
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

// getConnCtx 获取连接上下文。
//
// 这里刻意不做任何计时打点：dispatch 一条命令会经过本函数多次，曾经的
// lastUsed 打点让每条命令多付 3~4 次 time.Now（pprof 实测占总采样 34%），
// 而那个字段从未被任何逻辑消费——观测需求出现时应改用采样而非全量打点。
func getConnCtx(conn redcon.Conn) *connCtx {
	if c, ok := conn.Context().(*connCtx); ok && c != nil {
		return c
	}

	connMu.RLock()
	defer connMu.RUnlock()
	if c, ok := connCtxs[conn]; ok {
		return c
	}
	return &connCtx{}
}

// setConnCtx 设置连接上下文
func setConnCtx(conn redcon.Conn, c *connCtx) {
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

// connectionCount 返回当前活跃连接总数（供 INFO 暴露）。
func connectionCount() int {
	connMu.RLock()
	defer connMu.RUnlock()
	return len(connCtxs)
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
	connMu.Lock()
	defer connMu.Unlock()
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
