package redis

import (
	"strings"
	"testing"
)

func TestRequestAccounting(t *testing.T) {
	m := newTxManager(t)
	s := newTxSession(t, m, "t")
	s.s.SetAOF(&recordingAOF{})
	// 预先占满限流窗口。直接设置一个未来的窗口，避免跨秒造成误判。
	s.tenant.SetQPSLimit(1)
	s.tenant.qps.state.Store(packRateState(nowSecond()+60, 1))
	s.send("PING")
	s.send("SELECT", "16")
	s.send("GET", "k")
	s.tenant.SetQPSLimit(100)
	s.send("SET", "k")
	s.send("SET", "k", "v")
	s.send("UNKNOWN")
	want := RequestStats{Received: 6, Succeeded: 2, Failed: 3, Limited: 1}
	if got := s.tenant.RequestStats(); got != want || m.RequestStats() != want {
		t.Fatalf("请求结果错误，租户 %+v，进程 %+v", got, m.RequestStats())
	}
	getConnCtx(s.conn).authenticated = false
	s.send("GET", "k")
	if s.tenant.RequestStats() != want || m.RequestStats().Failed != 4 {
		t.Fatal("未认证请求应仅计入全局")
	}
}

func TestHelloRenegotiation(t *testing.T) {
	s := newTxSession(t, newTxManager(t), "t")
	for _, proto := range []string{"3", "3", "2", "3"} {
		out := &bufferConn{base: s.conn}
		s.s.dispatch(out, makeCommand("HELLO", proto))
		prefix := "%7\r\n"
		if proto == "2" {
			prefix = "*14\r\n"
		}
		if !strings.HasPrefix(string(out.take()), prefix) {
			t.Fatalf("HELLO %s 回复协议错误", proto)
		}
	}
}

func TestInfoTenantConnections(t *testing.T) {
	m := newTxManager(t)
	a := newTxSession(t, m, "t")
	b := newTxSession(t, m, "t")
	for _, s := range []*txSession{a, b} {
		setConnCtx(s.conn, getConnCtx(s.conn))
		t.Cleanup(func() { removeConnCtx(s.conn) })
	}
	authenticate(b.conn, "other")
	if got := a.send("INFO", "clients").last(); !strings.Contains(got, "connected_clients:1\r\n") {
		t.Fatal("租户连接数包含其他租户")
	}
	authenticate(b.conn, "t")
	if a.tenant.ConnectedClients() != 2 {
		t.Fatal("重新认证后未切换租户统计")
	}
	removeConnCtxEntry(b.conn)
	if a.tenant.ConnectedClients() != 1 {
		t.Fatal("断开后未释放连接计数")
	}
}
