package redis

import (
	"strconv"
	"strings"
	"testing"

	"qlite-redis/config"
)

// TestEchoRoundTrip 覆盖 ECHO。
//
// 它看着无关紧要，实际是 redis-cli --pipe 的完成哨兵：--pipe 在数据末尾发一条
// ECHO，收到错误就会等到 30 秒超时退出，批量导入整条路径因此不可用。
func TestEchoRoundTrip(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	if got := sess.send("ECHO", "hello world").last(); got != "hello world" {
		t.Fatalf("ECHO 应原样回显，实际 %q", got)
	}
	if got := sess.send("ECHO", "").last(); got != "" {
		t.Fatalf("ECHO 空串应回空串，实际 %q", got)
	}
	if r := sess.send("ECHO"); len(r.errs) == 0 {
		t.Fatalf("ECHO 缺参数应报错，实际 %v", r.items)
	}
	if r := sess.send("ECHO", "a", "b"); len(r.errs) == 0 {
		t.Fatalf("ECHO 多参数应报错，实际 %v", r.items)
	}
}

func TestHelloProtocolNegotiation(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	// 无参数：返回服务器信息
	r := sess.send("HELLO")
	joined := strings.Join(r.items, ",")
	for _, want := range []string{"server", "qlite-redis", "version", config.Version, "proto", "2"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("HELLO 响应缺少 %q，实际 %v", want, r.items)
		}
	}

	// HELLO 2 应当成功
	if r := sess.send("HELLO", "2"); len(r.errs) != 0 {
		t.Fatalf("HELLO 2 应成功，实际 %v", r.errs)
	}

	// HELLO 3 应协商成功并在回复里报告 proto=3。
	// 回复本身就是 RESP3 形态（map），所以第一项是 "%7" 而不是 "*14"。
	r = sess.send("HELLO", "3")
	if len(r.errs) != 0 {
		t.Fatalf("HELLO 3 应协商成功，实际 %v", r.errs)
	}
	joined = strings.Join(r.items, ",")
	if !strings.Contains(joined, "proto") || !strings.Contains(joined, "3") {
		t.Fatalf("HELLO 3 的回复应报告 proto=3，实际 %v", r.items)
	}

	// 其余版本号仍回 NOPROTO——回 "unknown command" 会让部分客户端
	// 把它当致命错误，而不是回落到自己支持的版本
	if r := sess.send("HELLO", "4"); len(r.errs) == 0 || !strings.HasPrefix(r.errs[0], "NOPROTO") {
		t.Fatalf("HELLO 4 应返回 NOPROTO，实际 %v", r.items)
	}
	if r := sess.send("HELLO", "abc"); len(r.errs) == 0 {
		t.Fatalf("HELLO 非数字应报错，实际 %v", r.items)
	}
}

func TestHelloAuthAuthenticatesBeforeRESP3Reply(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	sess.conn.ctx = &connCtx{remoteAddr: "192.0.2.10:1000", id: int(connSeq.Add(1))}

	r := sess.send("HELLO", "3", "AUTH", "t", "p", "SETNAME", "go-redis")
	if len(r.errs) != 0 {
		t.Fatalf("HELLO 3 AUTH 应成功，实际 %v", r.errs)
	}
	cctx := getConnCtx(sess.conn)
	if !cctx.authenticated || cctx.instanceID != "t" {
		t.Fatalf("HELLO AUTH 未认证连接: authenticated=%v instance=%q", cctx.authenticated, cctx.instanceID)
	}
	if cctx.proto != 3 || cctx.name != "go-redis" {
		t.Fatalf("HELLO 协商状态错误: proto=%d name=%q", cctx.proto, cctx.name)
	}
}

func TestHelloAuthFailureAndSyntaxErrorDoNotCommitState(t *testing.T) {
	m := newTxManager(t)
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "wrong password", args: []string{"HELLO", "3", "AUTH", "t", "wrong"}},
		{name: "trailing syntax error", args: []string{"HELLO", "3", "AUTH", "t", "p", "BOGUS"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := newTxSession(t, m, "t")
			sess.conn.ctx = &connCtx{remoteAddr: "192.0.2.20:1000", id: int(connSeq.Add(1))}
			r := sess.send(tc.args...)
			if len(r.errs) == 0 {
				t.Fatalf("无效 HELLO AUTH 应报错，实际 %v", r.items)
			}
			cctx := getConnCtx(sess.conn)
			if cctx.authenticated || cctx.proto == 3 {
				t.Fatalf("失败后残留连接状态: authenticated=%v proto=%d", cctx.authenticated, cctx.proto)
			}
		})
	}
}

func TestClientSubcommands(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	// 未设置名字时 GETNAME 返回 nil
	if r := sess.send("CLIENT", "GETNAME"); r.nulls != 1 {
		t.Fatalf("未命名连接的 GETNAME 应返回 nil，实际 %v", r.items)
	}
	if got := sess.send("CLIENT", "SETNAME", "worker-1").last(); got != "OK" {
		t.Fatalf("CLIENT SETNAME 应返回 OK，实际 %q", got)
	}
	if got := sess.send("CLIENT", "GETNAME").last(); got != "worker-1" {
		t.Fatalf("CLIENT GETNAME 应返回 worker-1，实际 %q", got)
	}
	// 名字含空格会破坏 CLIENT LIST 的格式，Redis 明确拒绝
	if r := sess.send("CLIENT", "SETNAME", "bad name"); len(r.errs) == 0 {
		t.Fatalf("含空格的名字应被拒绝，实际 %v", r.items)
	}

	// go-redis 每次建连都会上报库信息，失败会在日志里刷错误
	if got := sess.send("CLIENT", "SETINFO", "LIB-NAME", "go-redis").last(); got != "OK" {
		t.Fatalf("CLIENT SETINFO LIB-NAME 应返回 OK，实际 %q", got)
	}
	if got := sess.send("CLIENT", "SETINFO", "LIB-VER", "9.21.0").last(); got != "OK" {
		t.Fatalf("CLIENT SETINFO LIB-VER 应返回 OK，实际 %q", got)
	}
	if r := sess.send("CLIENT", "SETINFO", "BOGUS", "x"); len(r.errs) == 0 {
		t.Fatalf("未知的 SETINFO 选项应报错，实际 %v", r.items)
	}

	info := sess.send("CLIENT", "INFO").last()
	for _, want := range []string{"name=worker-1", "lib-name=go-redis", "lib-ver=9.21.0", "resp=2"} {
		if !strings.Contains(info, want) {
			t.Fatalf("CLIENT INFO 缺少 %q，实际 %q", want, info)
		}
	}

	if id := sess.send("CLIENT", "ID").last(); id == "" || id == "0" {
		t.Fatalf("CLIENT ID 应返回非零序号，实际 %q", id)
	}
	if r := sess.send("CLIENT", "NOSUCHSUB"); len(r.errs) == 0 {
		t.Fatalf("未知子命令应报错，实际 %v", r.items)
	}
}

func TestConfigGetReflectsRealState(t *testing.T) {
	m := newTxManager(t)
	tenant, _ := m.GetTenant("t")
	sess := newTxSession(t, m, "t")

	tenant.SetMemoryLimit(12345678)
	tenant.SetEvictionPolicy(EvictAllKeysLRU)

	// CONFIG GET 的值必须来自真实状态，不能是编造的占位值
	r := sess.send("CONFIG", "GET", "maxmemory")
	joined := strings.Join(r.items, ",")
	if !strings.Contains(joined, "12345678") {
		t.Fatalf("maxmemory 应反映租户实际上限，实际 %v", r.items)
	}
	r = sess.send("CONFIG", "GET", "maxmemory-policy")
	if !strings.Contains(strings.Join(r.items, ","), "allkeys-lru") {
		t.Fatalf("maxmemory-policy 应反映租户实际策略，实际 %v", r.items)
	}

	// glob 匹配：redis-benchmark 用的就是通配形式
	r = sess.send("CONFIG", "GET", "maxmemory*")
	if len(r.items) < 5 {
		t.Fatalf("maxmemory* 应同时命中 maxmemory 与 maxmemory-policy，实际 %v", r.items)
	}

	if got := sess.send("CONFIG", "GET", "databases").last(); got != strconv.Itoa(NumDBs) {
		t.Fatalf("databases 应为 %d，实际 %q", NumDBs, got)
	}

	// 配额按租户下发，没有全局可写配置。假装成功比报错更糟：
	// 客户端会以为参数已生效
	if r := sess.send("CONFIG", "SET", "maxmemory", "999"); len(r.errs) == 0 {
		t.Fatalf("CONFIG SET 应明确报错而不是假装成功，实际 %v", r.items)
	}
	if r := sess.send("CONFIG", "NOSUCH"); len(r.errs) == 0 {
		t.Fatalf("未知子命令应报错，实际 %v", r.items)
	}
}

func TestCommandIntrospection(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	if got := sess.send("COMMAND", "COUNT").last(); got != strconv.Itoa(len(commandTable)) {
		t.Fatalf("COMMAND COUNT 应等于命令表条数 %d，实际 %q", len(commandTable), got)
	}

	// arity 取自命令表，保证与真实校验一致
	r := sess.send("COMMAND", "INFO", "get")
	joined := strings.Join(r.items, ",")
	if !strings.Contains(joined, "get") || !strings.Contains(joined, "readonly") {
		t.Fatalf("COMMAND INFO get 应含 get 与 readonly，实际 %v", r.items)
	}
	r = sess.send("COMMAND", "INFO", "set")
	if !strings.Contains(strings.Join(r.items, ","), "write") {
		t.Fatalf("COMMAND INFO set 应标记为 write，实际 %v", r.items)
	}
	// 未知命令返回 nil 元素，而不是报错
	if r := sess.send("COMMAND", "INFO", "nosuchcmd"); r.nulls != 1 {
		t.Fatalf("未知命令应返回 nil 元素，实际 %v", r.items)
	}
	// redis-cli 用 DOCS 做补全提示，拿不到就退化成无提示
	if r := sess.send("COMMAND", "DOCS"); len(r.errs) != 0 {
		t.Fatalf("COMMAND DOCS 不应报错，实际 %v", r.errs)
	}
}

// TestIntrospectCommandsRequireAuth 验证认证边界：
// HELLO 认证前可用（客户端靠它协商协议），其余内省命令必须先认证。
func TestIntrospectCommandsRequireAuth(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)

	unauth := func() *txConn {
		c := &txConn{}
		c.ctx = &connCtx{remoteAddr: "127.0.0.1:0", id: int(connSeq.Add(1))}
		return c
	}

	send := func(c *txConn, args ...string) *txConn {
		c.reset()
		srv.dispatch(c, makeCommand(args...))
		return c
	}

	if r := send(unauth(), "HELLO"); len(r.errs) != 0 {
		t.Fatalf("HELLO 应在认证前可用，实际 %v", r.errs)
	}
	for _, cmd := range [][]string{
		{"ECHO", "x"},
		{"CLIENT", "ID"},
		{"CONFIG", "GET", "maxmemory"},
		{"COMMAND", "COUNT"},
	} {
		r := send(unauth(), cmd...)
		if len(r.errs) == 0 || !strings.HasPrefix(r.errs[0], "NOAUTH") {
			t.Fatalf("%s 未认证时应回 NOAUTH，实际 %v", cmd[0], r.items)
		}
	}
}
