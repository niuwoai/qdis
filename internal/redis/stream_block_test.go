package redis

import (
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

const streamTestDeadline = 3 * time.Second

// 每个连接单独持有命令缓冲，使用真实 dispatch 检查 RESP 帧和外层锁。
func (f *streamFixture) client(proto int) *bufferConn {
	c := newAuthedConn(f.tenant.InstanceID)
	getConnCtx(c).proto = proto
	return &bufferConn{base: c}
}

func (f *streamFixture) send(c *bufferConn, args ...string) string {
	f.s.dispatch(c, makeCommand(args...))
	return string(c.take())
}

func (f *streamFixture) async(c *bufferConn, args ...string) <-chan string {
	result := make(chan string, 1)
	go func() { result <- f.send(c, args...) }()
	f.t.Cleanup(func() { _ = f.s.Stop() })
	return result
}

func (f *streamFixture) waiters(n int) {
	f.t.Helper()
	until := time.Now().Add(streamTestDeadline)
	for f.tenant.blocking.waiterCount() != n {
		if time.Now().After(until) {
			f.t.Fatalf("等待连接数期望 %d，实际 %d", n, f.tenant.blocking.waiterCount())
		}
		time.Sleep(time.Millisecond)
	}
}

func streamReply(t *testing.T, result <-chan string) string {
	t.Helper()
	select {
	case reply := <-result:
		return reply
	case <-time.After(streamTestDeadline):
		t.Fatal("流读取未及时返回")
		return ""
	}
}

func TestStreamBlockNullAndTimeout(t *testing.T) {
	for _, proto := range []int{2, 3} {
		for _, grouped := range []bool{false, true} {
			t.Run(fmt.Sprintf("RESP%d/group=%t", proto, grouped), func(t *testing.T) {
				f := newStreamFixture(t)
				g := f.seed("s", 0)
				log := &recordingAOF{}
				f.s.SetAOF(log)
				c := f.client(proto)
				want := "*-1\r\n"
				if proto == 3 {
					want = "_\r\n"
				}
				if got := f.send(c, "XREAD", "STREAMS", "s", "0"); got != want {
					t.Fatalf("非阻塞空读 %q", got)
				}
				watch := &txState{}
				f.tenant.watch.watch(watch, 0, []string{"s"})
				defer f.tenant.watch.unwatchAll(watch)
				args := []string{"XREAD", "BLOCK", "60", "STREAMS", "s", "$"}
				if grouped {
					args = []string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "60", "STREAMS", "s", ">"}
				}
				start := time.Now()
				if got := streamReply(t, f.async(c, args...)); got != want {
					t.Fatalf("超时应返回空帧，实际 %q", got)
				}
				if elapsed := time.Since(start); elapsed < 55*time.Millisecond || elapsed > time.Second {
					t.Fatalf("BLOCK 60 耗时 %v", elapsed)
				}
				if len(g.Consumers) != 0 || len(log.snapshot()) != 0 || watch.dirty.Load() || f.tenant.blocking.waiterCount() != 0 {
					t.Fatal("空等留下了消费者、日志、WATCH 失效或注册项")
				}
			})
		}
	}
}

func TestStreamBlockValidation(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("s", 1)
	for _, tc := range []struct {
		args []string
		msg  string
	}{
		{[]string{"XREAD", "BLOCK", "-1", "STREAMS", "a", "$"}, "ERR timeout is negative"},
		{[]string{"XREAD", "BLOCK", "9223372036854775807", "STREAMS", "a", "$"}, errStreamTimeout},
		{[]string{"XREAD", "BLOCK", "1.5", "STREAMS", "a", "$"}, errStreamTimeout},
		{[]string{"XREAD", "NOACK", "STREAMS", "a", "$"}, errMsgSyntax},
		{[]string{"XREAD", "STREAMS", "s", "absent", "0", ">"}, errMsgStreamBadID},
		{[]string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", "$"}, errMsgStreamBadID},
		{[]string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "01", "STREAMS", "s", ">"}, errStreamTimeout},
	} {
		if got := f.send(f.client(2), tc.args...); got != "-"+tc.msg+"\r\n" {
			t.Fatalf("命令 %v 返回 %q", tc.args, got)
		}
	}
}

func TestStreamBlockAnchorsAndBroadcast(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("a", 1)
	writer := f.client(2)
	args := []string{"XREAD", "COUNT", "1", "BLOCK", "0", "STREAMS", "a", "b", "c", "$", "$", "9"}
	r2, r3 := f.async(f.client(2), args...), f.async(f.client(3), args...)
	f.waiters(2)
	f.send(writer, "SELECT", "1")
	f.send(writer, "XADD", "b", "9", "f", "other-db")
	f.send(writer, "SELECT", "0")
	f.send(writer, "XADD", "c", "8", "f", "before-cursor")
	f.send(writer, "MULTI")
	for _, item := range [][2]string{{"a", "2"}, {"a", "3"}, {"b", "1"}, {"b", "2"}} {
		f.send(writer, "XADD", item[0], item[1], "f", "v")
	}
	if reply := streamReply(t, f.async(writer, "EXEC")); !strings.HasPrefix(reply, "*4\r\n") {
		t.Fatal(reply)
	}
	const a = "$1\r\na\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
	const b = "$1\r\nb\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
	if got := streamReply(t, r2); got != "*2\r\n*2\r\n"+a+"*2\r\n"+b {
		t.Fatalf("RESP2 多流读取 %q", got)
	}
	if got := streamReply(t, r3); got != "%2\r\n"+a+b {
		t.Fatalf("RESP3 多流读取 %q", got)
	}
	f.waiters(0)
	if got := f.send(writer, "XREAD", "STREAMS", "a", "3-0"); got != "*-1\r\n" {
		t.Fatalf("重复返回起点 %q", got)
	}
}

func TestStreamBlockGroupJournalAndWatch(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("a", 0)
	g := f.seed("b", 0)
	log := &recordingAOF{}
	f.s.SetAOF(log)
	watch := &txState{}
	f.tenant.watch.watch(watch, 0, []string{"b"})
	defer f.tenant.watch.unwatchAll(watch)
	read := f.async(f.client(3), "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "COUNT", "1", "NOACK", "STREAMS", "a", "b", ">", ">")
	f.waiters(1)
	// 锁住 AOF 屏障后走内部 XADD，以隔离组投递本身对 WATCH 和日志的影响。
	released := make(chan struct{})
	go func() {
		log.seq.Lock()
		defer log.seq.Unlock()
		f.tenant.WithAOFBarrier(func() {
			f.s.routeCommand(&replyCapture{}, f.tenant, f.db, "XADD", []string{"b", "1", "f", "v"})
		})
		close(released)
	}()
	select {
	case <-released:
	case <-time.After(streamTestDeadline):
		t.Fatal("空等期间持有 AOF 或租户数据锁")
	}
	if got := streamReply(t, read); got != "%1\r\n$1\r\nb\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n" {
		t.Fatalf("消费组回复 %q", got)
	}
	entries := log.snapshot()
	if len(entries) != 1 || entries[0].command != streamEffectCommand || !watch.dirty.Load() || len(g.Pending) != 0 || g.LastDelivered.Ms != 1 {
		t.Fatal("NOACK 投递、WATCH 或日志记录异常")
	}
	replayed := newStreamFixture(t)
	replayed.seed("a", 0)
	replayed.seed("b", 1)
	replayed.replay(entries[0])
	if !reflect.DeepEqual(streamGroupState(f.db), streamGroupState(replayed.db)) {
		t.Fatal("组投递回放后状态不一致")
	}
}

func TestStreamBlockGroupCompetition(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 0)
	log := &recordingAOF{}
	f.s.SetAOF(log)
	wait := func(name string) <-chan string {
		return f.async(f.client(2), "XREADGROUP", "GROUP", "g", name, "BLOCK", "0", "COUNT", "1", "STREAMS", "s", ">")
	}
	a, b := wait("a"), wait("b")
	f.waiters(2)
	writer := f.client(2)
	f.send(writer, "XADD", "s", "1", "f", "one")
	f.waiters(1)
	f.send(writer, "XADD", "s", "2", "f", "two")
	first, second := streamReply(t, a), streamReply(t, b)
	if first == second || !strings.Contains(first+second, "one") || !strings.Contains(first+second, "two") || len(g.Pending) != 2 || g.EntriesRead != 2 {
		t.Fatalf("同组竞争重复投递或丢失 %q %q", first, second)
	}
	entries := log.snapshot()
	if len(entries) != 4 || entries[0].command != "XADD" || entries[1].command != streamEffectCommand || entries[2].command != "XADD" || entries[3].command != streamEffectCommand {
		t.Fatalf("日志顺序或数量错误 %v", entries)
	}
	f.checkMemory()
}

func TestStreamBlockHistoryNeverWaits(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 3)
	f.seed("empty", 0)
	f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
	f.run("XDEL", "s", "2")
	for _, tc := range []struct{ id, entries string }{
		{"1", "*1\r\n*2\r\n$3\r\n2-0\r\n$-1\r\n"},
		{"2", "*1\r\n*2\r\n$3\r\n3-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"},
		{"3", "*0\r\n"},
	} {
		r := f.async(f.client(2), "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "COUNT", "1", "NOACK", "STREAMS", "s", "empty", tc.id, ">")
		if got := streamReply(t, r); got != "*1\r\n*2\r\n$1\r\ns\r\n"+tc.entries {
			t.Fatalf("历史起点 %s 返回 %q", tc.id, got)
		}
	}
	if g.LastDelivered.Ms != 3 || g.Pending[StreamID{Ms: 1}].DeliveryCount != 1 || g.Pending[StreamID{Ms: 3}].DeliveryCount != 2 {
		t.Fatal("历史重读改变游标或重复投递起点")
	}
}

func TestStreamBlockCancellation(t *testing.T) {
	for _, tc := range []struct{ action, want string }{
		{"destroy", "-NOGROUP"}, {"recreate", "-NOGROUP"}, {"delete", "-NOGROUP"}, {"flush", "-NOGROUP"},
		{"rename", "-NOGROUP"}, {"overwrite", "-WRONGTYPE"}, {"stop", "-" + errStreamStopped},
		{"deleteTenant", "-" + errStreamRetired}, {"replaceTenant", "-" + errStreamRetired}, {"snapshot", "-" + errStreamRetired},
	} {
		t.Run(tc.action, func(t *testing.T) {
			f := newStreamFixture(t)
			g := f.seed("s", 0)
			r := f.async(f.client(2), "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">")
			f.waiters(1)
			c := f.client(2)
			switch tc.action {
			case "destroy":
				f.send(c, "XGROUP", "DESTROY", "s", "g")
			case "recreate":
				f.send(c, "MULTI")
				f.send(c, "XGROUP", "DESTROY", "s", "g")
				f.send(c, "XGROUP", "CREATE", "s", "g", "0")
				f.send(c, "XADD", "s", "1", "f", "v")
				f.send(c, "EXEC")
			case "delete":
				f.send(c, "DEL", "s")
			case "flush":
				f.send(c, "FLUSHDB")
			case "rename":
				f.send(c, "RENAME", "s", "other")
			case "overwrite":
				f.send(c, "SET", "s", "other")
			case "stop":
				if err := f.s.Stop(); err != nil {
					t.Fatal(err)
				}
			case "deleteTenant":
				if err := f.s.manager.DeleteTenant(f.tenant.InstanceID); err != nil {
					t.Fatal(err)
				}
			case "replaceTenant":
				f.s.manager.SetTenant(f.s.manager.NewTenantForPersistence(f.tenant.InstanceID, "", 0, 0, 0))
			case "snapshot":
				other := newStreamFixture(t)
				f.s.manager.InstallReplicaSnapshot(other.s.manager)
			}
			if got := streamReply(t, r); !strings.HasPrefix(got, tc.want) || len(g.Consumers) != 0 {
				t.Fatalf("取消等待结果 %q", got)
			}
			f.waiters(0)
		})
	}
}

func TestStreamBlockTCPDisconnectAndPipeline(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 0)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- f.s.Serve(ln) }()
	t.Cleanup(func() {
		_ = ln.Close()
		_ = f.s.Stop()
		if err := <-served; err != nil {
			t.Error(err)
		}
	})
	c, err := net.DialTimeout("tcp", ln.Addr().String(), streamTestDeadline)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(streamTestDeadline)); err != nil {
		t.Fatal(err)
	}
	send := func(data string) {
		t.Helper()
		if _, err := io.WriteString(c, data); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(want string) {
		t.Helper()
		buf := make([]byte, len(want))
		if _, err := io.ReadFull(c, buf); err != nil || string(buf) != want {
			t.Fatalf("回环帧 %q，期望 %q，错误 %v", buf, want, err)
		}
	}
	send("*3\r\n$4\r\nAUTH\r\n$7\r\nstreams\r\n$0\r\n\r\nXREAD BLOCK 0 STREAMS q $\r\n")
	expect("+OK\r\n")
	f.waiters(1)
	send("PING\r\nECHO next\r\n")
	f.send(f.client(2), "XADD", "q", "1", "f", "v")
	expect("*1\r\n*2\r\n$1\r\nq\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n+PONG\r\n$4\r\nnext\r\n")
	send("XREADGROUP GROUP g c BLOCK 0 STREAMS s >\r\nSET after-block queued\r\n")
	f.waiters(1)
	wantTenant, wantGlobal := f.tenant.RequestStats(), f.s.manager.RequestStats()
	wantTenant.Failed++
	wantGlobal.Failed++
	send("SET after-block pending\r\n")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	f.waiters(0)
	// 等 redcon 确认连接已回收，确保 dispatch 和后续帧处理已经结束。
	deadline := time.Now().Add(streamTestDeadline)
	for f.tenant.ConnectedClients() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("断连后仍有连接未回收")
		}
		time.Sleep(time.Millisecond)
	}
	if got := f.tenant.RequestStats(); got != wantTenant {
		t.Errorf("租户断连统计 %+v，期望 %+v", got, wantTenant)
	}
	if got := f.s.manager.RequestStats(); got != wantGlobal {
		t.Errorf("全局断连统计 %+v，期望 %+v", got, wantGlobal)
	}
	if f.db.KeyExists("after-block") {
		t.Error("断连取消后仍执行了流水线写入")
	}
	f.send(f.client(2), "XADD", "s", "1", "f", "v")
	if len(g.Pending) != 0 || len(g.Consumers) != 0 || !g.LastDelivered.IsZero() {
		t.Fatal("已断开连接仍在消费")
	}
}
