package redis

import (
	"math"
	"sync/atomic"

	"github.com/tidwall/redcon"
)

// 每个外部请求计一次。事务排队和 EXEC 各计一次，子命令、回放和脚本内部调用不重复计数。
type requestCounters struct {
	second    rateCounter
	received  atomic.Uint64
	succeeded atomic.Uint64
	failed    atomic.Uint64
	limited   atomic.Uint64
}

type RequestStats struct {
	Received  uint64 `json:"received"`
	Succeeded uint64 `json:"succeeded"`
	Failed    uint64 `json:"failed"`
	Limited   uint64 `json:"rate_limited"`
}

func (r *requestCounters) receive() {
	r.received.Add(1)
	r.second.allow(math.MaxUint32, nowSecond())
}

func (r *requestCounters) snapshot() RequestStats {
	return RequestStats{Received: r.received.Load(), Succeeded: r.succeeded.Load(), Failed: r.failed.Load(), Limited: r.limited.Load()}
}

func (ts *TenantStore) RequestStats() RequestStats   { return ts.requests.snapshot() }
func (tm *TenantManager) RequestStats() RequestStats { return tm.requests.snapshot() }
func (ts *TenantStore) RequestQPS() int              { return ts.requests.second.current(nowSecond()) }

// requestConn 位于 RESP 编码和日志确认之外，能看到提前返回及 MISCONF。
// 复用每个连接自己的包装器，避免普通 GET 每次多分配一个对象。
type requestConn struct {
	redcon.Conn
	failed, limited, array bool
}

func (c *requestConn) WriteError(msg string) {
	if !c.array {
		c.failed = true
	}
	c.Conn.WriteError(msg)
}

func (c *requestConn) WriteArray(n int) {
	c.array = true
	c.Conn.WriteArray(n)
}

func (c *requestConn) WriteRaw(frame []byte) {
	if !c.array && len(frame) > 0 && frame[0] == '-' {
		c.failed = true
	}
	c.Conn.WriteRaw(frame)
}

func (c *requestConn) finish(global *requestCounters, tenant *TenantStore) {
	c.countResult(global)
	if tenant != nil {
		c.countResult(&tenant.requests)
	}
	c.Conn = nil
}

func (c *requestConn) countResult(r *requestCounters) {
	switch {
	case c.limited:
		r.limited.Add(1)
	case c.failed:
		r.failed.Add(1)
	default:
		r.succeeded.Add(1)
	}
}

func rejectLimited(conn redcon.Conn, msg string) {
	getConnCtx(conn).outcome.limited = true
	conn.WriteError(msg)
}

// 认证与移除都与遍历共享 connMu，订阅连接在真正退出时才从表中摘除。
func (ts *TenantStore) ConnectedClients() int {
	connMu.RLock()
	defer connMu.RUnlock()
	n := 0
	for _, ctx := range connCtxs {
		if ctx.authenticated && ctx.instanceID == ts.InstanceID {
			n++
		}
	}
	return n
}
