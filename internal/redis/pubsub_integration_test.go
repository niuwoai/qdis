package redis

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// startTestServer 在随机端口上拉起一个 Redis 协议服务器，返回地址。
func startTestServer(t *testing.T) (string, *TenantManager) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("探测空闲端口失败: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	m := NewTenantManager()
	if err := m.CreateTenant("t", "p", 1<<30, 1<<20, 1<<20); err != nil {
		t.Fatalf("创建租户失败: %v", err)
	}
	srv := NewServer(addr, m)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		_ = srv.Stop()
		_ = m.DeleteTenant("t")
	})

	// 等待端口就绪
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.Dial("tcp", addr); err == nil {
			_ = c.Close()
			return addr, m
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("服务器在 %s 上没有就绪", addr)
	return "", nil
}

// testClient 是一个最小 RESP 客户端，只做测试用。
type testClient struct {
	conn net.Conn
	rd   *bufio.Reader
	t    *testing.T
}

func dialTestClient(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("连接失败: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &testClient{conn: conn, rd: bufio.NewReader(conn), t: t}
	c.send("AUTH", "t", "p")
	if line := c.readLine(); !strings.HasPrefix(line, "+OK") {
		t.Fatalf("AUTH 失败: %q", line)
	}
	return c
}

func (c *testClient) send(args ...string) {
	c.t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := c.conn.Write([]byte(b.String())); err != nil {
		c.t.Fatalf("发送失败: %v", err)
	}
}

// readLine 读一行响应，超时视为失败。
func (c *testClient) readLine() string {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := c.rd.ReadString('\n')
	if err != nil {
		c.t.Fatalf("读取响应失败: %v", err)
	}
	return strings.TrimRight(line, "\r\n")
}

// readFrame 读一个完整的 RESP 数组帧，返回其中的 bulk 字符串与整数。
func (c *testClient) readFrame() []string {
	c.t.Helper()
	header := c.readLine()
	if !strings.HasPrefix(header, "*") {
		return []string{header}
	}
	var n int
	fmt.Sscanf(header, "*%d", &n)
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		item := c.readLine()
		switch {
		case strings.HasPrefix(item, "$"):
			var size int
			fmt.Sscanf(item, "$%d", &size)
			if size < 0 {
				out = append(out, "")
				continue
			}
			out = append(out, c.readLine())
		case strings.HasPrefix(item, ":"):
			out = append(out, strings.TrimPrefix(item, ":"))
		default:
			out = append(out, item)
		}
	}
	return out
}

// TestPubSubDeliversWithoutSubscriberTraffic 是本次修复的核心回归用例。
//
// 修复前：redcon 只在连接自身的读循环里 Flush，订阅端不发命令就永远收不到消息。
// 这里的订阅端在 SUBSCRIBE 之后完全静默，必须仍能收到推送。
func TestPubSubDeliversWithoutSubscriberTraffic(t *testing.T) {
	addr, _ := startTestServer(t)

	sub := dialTestClient(t, addr)
	sub.send("SUBSCRIBE", "news")
	if frame := sub.readFrame(); len(frame) != 3 || frame[0] != "subscribe" || frame[1] != "news" || frame[2] != "1" {
		t.Fatalf("订阅确认异常: %v", frame)
	}

	pub := dialTestClient(t, addr)
	pub.send("PUBLISH", "news", "hello")
	if got := pub.readLine(); got != ":1" {
		t.Fatalf("PUBLISH 应报告 1 个接收者，实际 %q", got)
	}

	frame := sub.readFrame()
	want := []string{"message", "news", "hello"}
	if len(frame) != 3 || frame[0] != want[0] || frame[1] != want[1] || frame[2] != want[2] {
		t.Fatalf("订阅端收到的消息不对: 期望 %v，实际 %v", want, frame)
	}
}

func TestPubSubPatternDelivery(t *testing.T) {
	addr, _ := startTestServer(t)

	sub := dialTestClient(t, addr)
	sub.send("PSUBSCRIBE", "news.*")
	if frame := sub.readFrame(); len(frame) != 3 || frame[0] != "psubscribe" {
		t.Fatalf("模式订阅确认异常: %v", frame)
	}

	pub := dialTestClient(t, addr)
	pub.send("PUBLISH", "news.sports", "goal")
	_ = pub.readLine()

	frame := sub.readFrame()
	if len(frame) != 4 || frame[0] != "pmessage" || frame[1] != "news.*" ||
		frame[2] != "news.sports" || frame[3] != "goal" {
		t.Fatalf("pmessage 帧不对: %v", frame)
	}
}

// TestPubSubConcurrentPublishersKeepFramesIntact 验证多个发布者并发推送时
// RESP 帧不会互相撕裂——修复前多个 goroutine 直接写同一个写缓冲会导致乱码。
func TestPubSubConcurrentPublishersKeepFramesIntact(t *testing.T) {
	addr, _ := startTestServer(t)

	sub := dialTestClient(t, addr)
	sub.send("SUBSCRIBE", "ch")
	sub.readFrame()

	const publishers, perPublisher = 4, 25
	for p := 0; p < publishers; p++ {
		go func(id int) {
			pub, err := net.Dial("tcp", addr)
			if err != nil {
				return
			}
			defer pub.Close()
			w := bufio.NewWriter(pub)
			fmt.Fprintf(w, "*3\r\n$4\r\nAUTH\r\n$1\r\nt\r\n$1\r\np\r\n")
			for i := 0; i < perPublisher; i++ {
				msg := fmt.Sprintf("p%d-m%d", id, i)
				fmt.Fprintf(w, "*3\r\n$7\r\nPUBLISH\r\n$2\r\nch\r\n$%d\r\n%s\r\n", len(msg), msg)
			}
			_ = w.Flush()
			// 给服务端留出投递时间再断开
			time.Sleep(2 * time.Second)
		}(p)
	}

	seen := make(map[string]bool)
	for i := 0; i < publishers*perPublisher; i++ {
		frame := sub.readFrame()
		if len(frame) != 3 || frame[0] != "message" || frame[1] != "ch" {
			t.Fatalf("第 %d 帧结构被破坏: %v", i, frame)
		}
		if seen[frame[2]] {
			t.Fatalf("消息重复投递: %s", frame[2])
		}
		seen[frame[2]] = true
	}
	if len(seen) != publishers*perPublisher {
		t.Fatalf("期望收到 %d 条消息，实际 %d 条", publishers*perPublisher, len(seen))
	}
}

func TestSubscribeModeRestrictsCommands(t *testing.T) {
	addr, _ := startTestServer(t)

	c := dialTestClient(t, addr)
	c.send("SUBSCRIBE", "ch")
	c.readFrame()

	// 订阅模式下禁止普通命令
	c.send("GET", "foo")
	if got := c.readLine(); !strings.HasPrefix(got, "-ERR") {
		t.Fatalf("订阅模式下 GET 应被拒绝，实际 %q", got)
	}

	// PING 仍然可用
	c.send("PING")
	if got := c.readLine(); got != "+PONG" {
		t.Fatalf("订阅模式下 PING 应可用，实际 %q", got)
	}

	// 取消订阅后恢复普通命令
	c.send("UNSUBSCRIBE", "ch")
	if frame := c.readFrame(); len(frame) != 3 || frame[0] != "unsubscribe" || frame[2] != "0" {
		t.Fatalf("退订确认异常: %v", frame)
	}
	c.send("SET", "foo", "bar")
	if got := c.readLine(); got != "+OK" {
		t.Fatalf("退订后应能执行普通命令，实际 %q", got)
	}
	c.send("GET", "foo")
	if got := c.readLine(); got != "$3" {
		t.Fatalf("退订后 GET 响应异常: %q", got)
	}
	if got := c.readLine(); got != "bar" {
		t.Fatalf("退订后 GET 取到 %q", got)
	}
}

// TestSubscriberDisconnectCleansUp 验证订阅连接断开后订阅关系被回收，
// 不会在 hub 里留下指向死连接的引用。
func TestSubscriberDisconnectCleansUp(t *testing.T) {
	addr, _ := startTestServer(t)

	sub := dialTestClient(t, addr)
	sub.send("SUBSCRIBE", "ch")
	sub.readFrame()

	pub := dialTestClient(t, addr)
	pub.send("PUBSUB", "NUMSUB", "ch")
	if frame := pub.readFrame(); len(frame) != 2 || frame[1] != "1" {
		t.Fatalf("订阅数应为 1，实际 %v", frame)
	}

	_ = sub.conn.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pub.send("PUBSUB", "NUMSUB", "ch")
		if frame := pub.readFrame(); len(frame) == 2 && frame[1] == "0" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("订阅连接断开后订阅关系没有被回收")
}
