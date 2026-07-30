package redis

import (
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/tidwall/redcon"
)

const (
	// subscriberOutboxSize 是单个订阅连接的待发送帧数上限。
	// 队列写满说明消费者跟不上发布速度，此时断开该连接而不是让发布者一起卡住。
	subscriberOutboxSize = 1024
	// subscriberWriteTimeout 是向订阅者写 socket 的超时。
	// 半死连接（对端不读也不发 RST）不能无限期占住写 goroutine。
	subscriberWriteTimeout = 5 * time.Second
)

// subscriber 是一条被服务端接管（detach）的连接。
//
// 背景：redcon 只在连接自身的读循环里 Flush 写缓冲。发布者从别的 goroutine
// 往订阅者的 Conn 上写，字节会一直留在缓冲区发不出去；两个发布者同时写还会
// 撕裂 RESP 帧。这里把连接从 redcon 的循环里 detach 出来自管：
//
//   - 所有出站帧先编码成完整的字节切片，再投递到 outbox
//   - 唯一的 writer goroutine 顺序消费 outbox 并 Flush，因此帧不会交错
//   - 发布者只做一次非阻塞入队，永远不会被慢消费者阻塞
type subscriber struct {
	dc         redcon.DetachedConn
	origConn   redcon.Conn // connCtxs 的 key 是原始连接，清理时必须用它
	instanceID string
	// resp3 决定推送帧用 `>`（push）还是 `*`（array）。
	// 帧在这里是手工编码的，绕过了 dispatch 的连接包装，因此要自己记住。
	resp3 bool

	outbox chan []byte
	done   chan struct{}
	once   sync.Once
}

func newSubscriber(dc redcon.DetachedConn, origConn redcon.Conn, instanceID string, resp3 bool) *subscriber {
	return &subscriber{
		dc:         dc,
		origConn:   origConn,
		instanceID: instanceID,
		resp3:      resp3,
		outbox:     make(chan []byte, subscriberOutboxSize),
		done:       make(chan struct{}),
	}
}

// appendPushHeader 写出推送帧的头部：RESP3 用 `>`，RESP2 退化成普通数组。
func (sub *subscriber) appendPushHeader(b []byte, n int) []byte {
	if sub.resp3 {
		b = append(b, '>')
		b = strconv.AppendInt(b, int64(n), 10)
		return append(b, '\r', '\n')
	}
	return redcon.AppendArray(b, n)
}

// enqueue 把一个已编码完成的 RESP 帧投递给该订阅者。
// 返回 false 表示连接已关闭或队列已满（慢消费者），调用方应视其为已断开。
func (sub *subscriber) enqueue(frame []byte) bool {
	if len(frame) == 0 {
		return true
	}
	select {
	case <-sub.done:
		return false
	default:
	}
	select {
	case sub.outbox <- frame:
		return true
	case <-sub.done:
		return false
	default:
		// 队列积压说明对端消费不过来，直接踢掉，避免拖垮发布者和内存
		sub.shutdown()
		return false
	}
}

// writeLoop 顺序把 outbox 中的帧写入 socket。
func (sub *subscriber) writeLoop() {
	for {
		select {
		case frame := <-sub.outbox:
			if !sub.writeFrame(frame) {
				sub.shutdown()
				return
			}
		case <-sub.done:
			return
		}
	}
}

func (sub *subscriber) writeFrame(frame []byte) bool {
	if nc := sub.dc.NetConn(); nc != nil {
		if err := nc.SetWriteDeadline(time.Now().Add(subscriberWriteTimeout)); err == nil {
			defer func() { _ = nc.SetWriteDeadline(time.Time{}) }()
		}
	}
	sub.dc.WriteRaw(frame)
	return sub.dc.Flush() == nil
}

// drainAndClose 等待待发送帧写出后再关闭连接，用于 QUIT。
func (sub *subscriber) drainAndClose() {
	deadline := time.Now().Add(subscriberWriteTimeout)
	for len(sub.outbox) > 0 && time.Now().Before(deadline) {
		select {
		case <-sub.done:
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
	sub.shutdown()
}

// shutdown 关闭订阅连接，可重复调用，且可以从任意 goroutine 调用。
//
// 这里直接关底层 socket，而不是 dc.Close()：后者内部会 Flush 写缓冲，
// 与 writeLoop 正在进行的 Flush 构成对同一个 redcon.Writer 的数据竞争。
// 关掉 socket 后，阻塞中的 ReadCommand 和 Flush 都会立刻返回错误，
// 两个循环各自退出，写缓冲只由 writeLoop 一个 goroutine 碰。
func (sub *subscriber) shutdown() {
	sub.once.Do(func() {
		close(sub.done)
		if nc := sub.dc.NetConn(); nc != nil {
			_ = nc.Close()
			return
		}
		_ = sub.dc.Close()
	})
}

// bufferConn 是一个只写的 redcon.Conn，把响应编码进内存缓冲区而不是直接写 socket。
//
// 订阅连接的命令回复要先在这里攒成完整的一帧，再整帧投递到 outbox，
// 这样它与推送消息之间就不会在字节层面交错。
type bufferConn struct {
	buf    []byte
	base   redcon.Conn // 透传 Context/RemoteAddr 等与连接状态相关的方法
	closed bool        // QUIT 置位，由订阅循环负责真正断开
}

func (c *bufferConn) RemoteAddr() string {
	if c.base != nil {
		return c.base.RemoteAddr()
	}
	return ""
}
func (c *bufferConn) Context() interface{} {
	if c.base != nil {
		return c.base.Context()
	}
	return nil
}
func (c *bufferConn) SetContext(v interface{}) {
	if c.base != nil {
		c.base.SetContext(v)
	}
}

func (c *bufferConn) Close() error                   { c.closed = true; return nil }
func (c *bufferConn) WriteError(msg string)          { c.buf = redcon.AppendError(c.buf, msg) }
func (c *bufferConn) WriteString(str string)         { c.buf = redcon.AppendString(c.buf, str) }
func (c *bufferConn) WriteBulk(bulk []byte)          { c.buf = redcon.AppendBulk(c.buf, bulk) }
func (c *bufferConn) WriteBulkString(bulk string)    { c.buf = redcon.AppendBulkString(c.buf, bulk) }
func (c *bufferConn) WriteInt(num int)               { c.buf = redcon.AppendInt(c.buf, int64(num)) }
func (c *bufferConn) WriteInt64(num int64)           { c.buf = redcon.AppendInt(c.buf, num) }
func (c *bufferConn) WriteUint64(num uint64)         { c.buf = redcon.AppendUint(c.buf, num) }
func (c *bufferConn) WriteArray(count int)           { c.buf = redcon.AppendArray(c.buf, count) }
func (c *bufferConn) WriteNull()                     { c.buf = redcon.AppendNull(c.buf) }
func (c *bufferConn) WriteRaw(data []byte)           { c.buf = append(c.buf, data...) }
func (c *bufferConn) WriteAny(v interface{})         { c.buf = redcon.AppendAny(c.buf, v) }
func (c *bufferConn) SetReadBuffer(int)              {}
func (c *bufferConn) Detach() redcon.DetachedConn    { return nil }
func (c *bufferConn) ReadPipeline() []redcon.Command { return nil }
func (c *bufferConn) PeekPipeline() []redcon.Command { return nil }
func (c *bufferConn) NetConn() net.Conn              { return nil }

// take 取出已编码的帧并重置缓冲区。
func (c *bufferConn) take() []byte {
	frame := c.buf
	c.buf = nil
	return frame
}

// pushMessage 编码并投递一条 SUBSCRIBE 推送。
func (sub *subscriber) pushMessage(channel, message string) bool {
	var b []byte
	b = sub.appendPushHeader(b, 3)
	b = redcon.AppendBulkString(b, "message")
	b = redcon.AppendBulkString(b, channel)
	b = redcon.AppendBulkString(b, message)
	return sub.enqueue(b)
}

// pushPMessage 编码并投递一条 PSUBSCRIBE 推送。
func (sub *subscriber) pushPMessage(pattern, channel, message string) bool {
	var b []byte
	b = sub.appendPushHeader(b, 4)
	b = redcon.AppendBulkString(b, "pmessage")
	b = redcon.AppendBulkString(b, pattern)
	b = redcon.AppendBulkString(b, channel)
	b = redcon.AppendBulkString(b, message)
	return sub.enqueue(b)
}
