package redis

import (
	"errors"
	"net"
	"os"
	"time"

	"github.com/tidwall/redcon"
)

// redcon 同一连接串行调用 handler，只有 handler 返回后才会再读 socket、
// 报告断开。BLOCK 期间由唯一的预读者接管读端，退出并交还后再恢复 redcon。
// 不能直接读一个字节探活，否则会吞掉已经到达的下一条流水线命令。
type streamListener struct{ net.Listener }

func (l streamListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &streamConn{Conn: c}, nil
}

type streamConn struct {
	net.Conn
	pending []byte
}

func (c *streamConn) Read(p []byte) (int, error) {
	if len(c.pending) == 0 {
		return c.Conn.Read(p)
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	if len(c.pending) == 0 {
		c.pending = nil
	}
	return n, nil
}

const (
	streamReadBuffer = 4 << 10
	// 与 Redis 默认 client-query-buffer-limit 一致，防止无限等待时预读无界增长。
	streamQueryLimit = 1 << 30
)

// watchStreamConnection 在真正进入等待后调用。结束时用一次读截止时间中断
// 当前 Read，并等待预读者退出。没有探活定时器，也不并发操作 redcon 的解析器。
func watchStreamConnection(conn redcon.Conn) (<-chan struct{}, func()) {
	if wrapped, ok := conn.(*resp3Conn); ok {
		conn = wrapped.Conn
	}
	// BaseWriter 只识别 redcon 的原始连接。先剥掉请求结果统计层，
	// 否则同一流水线中 BLOCK 之前的回复会一直滞留到等待结束。
	if wrapped, ok := conn.(*requestConn); ok {
		conn = wrapped.Conn
	}
	if sub := getConnCtx(conn).sub; sub != nil {
		// 取消订阅后仍由已接管的读循环处理命令。
		conn = sub.dc
	}
	c, ok := conn.NetConn().(*streamConn)
	if !ok {
		return nil, func() {}
	}
	disconnected := make(chan struct{})
	if w := redcon.BaseWriter(conn); w != nil {
		if err := w.Flush(); err != nil {
			close(disconnected)
			_ = c.Close()
			return disconnected, func() {}
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var buf [streamReadBuffer]byte
		for {
			n, err := c.Conn.Read(buf[:])
			if len(c.pending)+n > streamQueryLimit {
				close(disconnected)
				_ = c.Close()
				return
			}
			c.pending = append(c.pending, buf[:n]...)
			if err != nil {
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					close(disconnected)
				}
				return
			}
		}
	}()
	return disconnected, func() {
		if err := c.SetReadDeadline(time.Now()); err != nil {
			_ = c.Close()
		}
		<-done
		if err := c.SetReadDeadline(time.Time{}); err != nil {
			_ = c.Close()
		}
	}
}
