package redis

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/tidwall/redcon"
)

// txConn 是一条已认证的假连接，记录收到的全部响应片段。
type txConn struct {
	replayConn
	items []string
	nulls int
	errs  []string
}

func (c *txConn) WriteError(msg string) {
	c.errs = append(c.errs, msg)
	c.items = append(c.items, "!"+msg)
}
func (c *txConn) WriteString(str string)      { c.items = append(c.items, str) }
func (c *txConn) WriteBulkString(bulk string) { c.items = append(c.items, bulk) }
func (c *txConn) WriteBulk(bulk []byte)       { c.items = append(c.items, string(bulk)) }
func (c *txConn) WriteInt(n int)              { c.items = append(c.items, strconv.Itoa(n)) }
func (c *txConn) WriteInt64(n int64)          { c.items = append(c.items, strconv.FormatInt(n, 10)) }
func (c *txConn) WriteNull()                  { c.nulls++; c.items = append(c.items, "(nil)") }
func (c *txConn) WriteArray(n int)            { c.items = append(c.items, fmt.Sprintf("*%d", n)) }

// 解开持久化确认后一次写出的完整 RESP2 帧，保持与逐段回复相同的断言。
func (c *txConn) WriteRaw(b []byte) {
	n, r := redcon.ReadNextRESP(b)
	if n == 0 || n != len(b) || string(b) == "*-1\r\n" {
		c.items = append(c.items, strings.TrimRight(string(b), "\r\n"))
		return
	}
	switch r.Type {
	case redcon.Array:
		c.WriteArray(r.Count)
		r.ForEach(func(item redcon.RESP) bool { c.WriteRaw(item.Raw); return true })
	case redcon.Error:
		c.WriteError(r.String())
	case redcon.Bulk:
		if string(b) == "$-1\r\n" {
			c.WriteNull()
		} else {
			c.WriteBulk(r.Bytes())
		}
	default:
		c.WriteString(r.String())
	}
}

func (c *txConn) last() string {
	if len(c.items) == 0 {
		return ""
	}
	return c.items[len(c.items)-1]
}

func (c *txConn) reset() {
	c.items = nil
	c.nulls = 0
	c.errs = nil
}

// txSession 把「一条连接 + 一个租户」打包，便于按顺序发命令
type txSession struct {
	s      *Server
	tenant *TenantStore
	conn   *txConn
}

func newTxSession(t *testing.T, m *TenantManager, instanceID string) *txSession {
	t.Helper()
	tenant, err := m.GetTenant(instanceID)
	if err != nil {
		t.Fatal(err)
	}
	c := &txConn{}
	c.ctx = &connCtx{instanceID: instanceID, authenticated: true, remoteAddr: "127.0.0.1:0", id: int(connSeq.Add(1))}
	return &txSession{s: NewServer(":0", m), tenant: tenant, conn: c}
}

// send 走完整的 dispatch 路径，事务拦截、屏障锁、入队都在里面
func (sess *txSession) send(args ...string) *txConn {
	sess.conn.reset()
	sess.s.dispatch(sess.conn, makeCommand(args...))
	return sess.conn
}

func newTxManager(t *testing.T) *TenantManager {
	t.Helper()
	m := NewTenantManager()
	if err := m.CreateTenant("t", "p", 1<<30, 1<<24, 1<<24); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func TestTransactionBasicFlow(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	if got := sess.send("MULTI").last(); got != "OK" {
		t.Fatalf("MULTI 应返回 OK，实际 %q", got)
	}
	if got := sess.send("SET", "k", "v").last(); got != "QUEUED" {
		t.Fatalf("MULTI 期间命令应返回 QUEUED，实际 %q", got)
	}
	if got := sess.send("INCR", "n").last(); got != "QUEUED" {
		t.Fatalf("应返回 QUEUED，实际 %q", got)
	}

	// 入队期间不应产生任何实际写入
	probe := newTxSession(t, m, "t")
	if got := probe.send("GET", "k"); got.nulls != 1 {
		t.Fatalf("EXEC 之前不应写入，GET 得到 %v", got.items)
	}

	r := sess.send("EXEC")
	if r.items[0] != "*2" {
		t.Fatalf("EXEC 应返回长度为 2 的数组，实际 %v", r.items)
	}
	if r.items[1] != "OK" || r.items[2] != "1" {
		t.Fatalf("EXEC 结果不符，实际 %v", r.items)
	}
	if got := probe.send("GET", "k").last(); got != "v" {
		t.Fatalf("EXEC 后应能读到 v，实际 %q", got)
	}
}

func TestTransactionDiscard(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	sess.send("MULTI")
	sess.send("SET", "k", "v")
	if got := sess.send("DISCARD").last(); got != "OK" {
		t.Fatalf("DISCARD 应返回 OK，实际 %q", got)
	}
	if got := sess.send("GET", "k"); got.nulls != 1 {
		t.Fatalf("DISCARD 后不应有写入，实际 %v", got.items)
	}
	if got := sess.send("EXEC").last(); !strings.Contains(got, "EXEC without MULTI") {
		t.Fatalf("DISCARD 之后 EXEC 应报错，实际 %q", got)
	}
}

func TestTransactionStateErrors(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	if got := sess.send("EXEC").last(); !strings.Contains(got, "EXEC without MULTI") {
		t.Fatalf("裸 EXEC 应报错，实际 %q", got)
	}
	if got := sess.send("DISCARD").last(); !strings.Contains(got, "DISCARD without MULTI") {
		t.Fatalf("裸 DISCARD 应报错，实际 %q", got)
	}

	sess.send("MULTI")
	if got := sess.send("MULTI").last(); !strings.Contains(got, "can not be nested") {
		t.Fatalf("MULTI 不应嵌套，实际 %q", got)
	}
	if got := sess.send("WATCH", "k").last(); !strings.Contains(got, "WATCH inside MULTI") {
		t.Fatalf("MULTI 内 WATCH 应报错，实际 %q", got)
	}
	sess.send("DISCARD")
}

// TestTransactionQueueTimeErrorAborts 验证入队阶段的错误会让整个事务作废，
// 而不是执行一半。这是 Redis 的语义，也是「要么全做要么全不做」的前提。
func TestTransactionQueueTimeErrorAborts(t *testing.T) {
	cases := []struct {
		name string
		bad  []string
	}{
		{"未知命令", []string{"NOSUCHCOMMAND", "x"}},
		{"参数过少", []string{"SET", "onlykey"}},
		{"参数过多", []string{"GET", "a", "b"}},
		{"事务内订阅", []string{"SUBSCRIBE", "ch"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newTxManager(t)
			sess := newTxSession(t, m, "t")

			sess.send("MULTI")
			sess.send("SET", "good", "1")
			if r := sess.send(tc.bad...); len(r.errs) == 0 {
				t.Fatalf("入队时应报错，实际 %v", r.items)
			}

			r := sess.send("EXEC")
			if len(r.errs) == 0 || !strings.Contains(r.errs[0], "EXECABORT") {
				t.Fatalf("EXEC 应以 EXECABORT 失败，实际 %v", r.items)
			}
			if got := sess.send("GET", "good"); got.nulls != 1 {
				t.Fatalf("事务作废后不应有任何写入，实际 %v", got.items)
			}
		})
	}
}

// TestTransactionRuntimeErrorDoesNotAbort 验证运行期错误只影响那一条命令。
// Redis 不回滚：其余命令照常执行，错误作为结果数组里的一项返回。
func TestTransactionRuntimeErrorDoesNotAbort(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	sess.send("RPUSH", "mylist", "a")

	sess.send("MULTI")
	sess.send("SET", "before", "1")
	sess.send("INCR", "mylist") // WRONGTYPE，运行期才发现
	sess.send("SET", "after", "1")

	r := sess.send("EXEC")
	if r.items[0] != "*3" {
		t.Fatalf("应返回 3 个结果，实际 %v", r.items)
	}
	if len(r.errs) != 1 || !strings.Contains(r.errs[0], "WRONGTYPE") {
		t.Fatalf("中间那条应报 WRONGTYPE，实际 %v", r.items)
	}
	// 前后两条都应生效
	probe := newTxSession(t, m, "t")
	if got := probe.send("GET", "before").last(); got != "1" {
		t.Fatalf("出错命令之前的写入应生效，实际 %q", got)
	}
	if got := probe.send("GET", "after").last(); got != "1" {
		t.Fatalf("出错命令之后的写入应生效，实际 %q", got)
	}
}

func TestWatchAbortsOnModification(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	other := newTxSession(t, m, "t")

	sess.send("SET", "k", "1")
	sess.send("WATCH", "k")
	sess.send("MULTI")
	sess.send("SET", "k", "fromtx")

	// 另一条连接抢先改了被监视的 key
	other.send("SET", "k", "fromother")

	r := sess.send("EXEC")
	if r.nulls != 1 {
		t.Fatalf("被监视的 key 被改动后 EXEC 应返回 nil，实际 %v", r.items)
	}
	if got := other.send("GET", "k").last(); got != "fromother" {
		t.Fatalf("事务不应生效，k 应仍为 fromother，实际 %q", got)
	}
}

func TestWatchAllowsUnmodified(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	other := newTxSession(t, m, "t")

	sess.send("SET", "watched", "1")
	sess.send("WATCH", "watched")
	// 改的是别的 key，不应影响事务
	other.send("SET", "unrelated", "x")

	sess.send("MULTI")
	sess.send("SET", "watched", "2")
	r := sess.send("EXEC")
	if r.nulls != 0 || r.items[0] != "*1" {
		t.Fatalf("未被改动时 EXEC 应正常执行，实际 %v", r.items)
	}
	if got := other.send("GET", "watched").last(); got != "2" {
		t.Fatalf("事务应生效，实际 %q", got)
	}
}

func TestUnwatchClearsWatches(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	other := newTxSession(t, m, "t")

	sess.send("SET", "k", "1")
	sess.send("WATCH", "k")
	if got := sess.send("UNWATCH").last(); got != "OK" {
		t.Fatalf("UNWATCH 应返回 OK，实际 %q", got)
	}
	other.send("SET", "k", "changed")

	sess.send("MULTI")
	sess.send("SET", "k", "fromtx")
	if r := sess.send("EXEC"); r.nulls != 0 {
		t.Fatalf("UNWATCH 之后不应再作废，实际 %v", r.items)
	}
}

// TestWatchClearedAfterExec 验证 EXEC 之后监视关系被解除，
// 否则下一个事务会被上一轮的改动无端作废。
func TestWatchClearedAfterExec(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	other := newTxSession(t, m, "t")

	sess.send("WATCH", "k")
	sess.send("MULTI")
	sess.send("SET", "other", "1")
	sess.send("EXEC")

	other.send("SET", "k", "changed")

	sess.send("MULTI")
	sess.send("SET", "x", "1")
	if r := sess.send("EXEC"); r.nulls != 0 {
		t.Fatalf("上一轮的 WATCH 不应影响下一个事务，实际 %v", r.items)
	}
}

// TestTransactionIsAtomicUnderConcurrentWrites 是本次改动最关键的一条用例。
//
// 事务往同一个列表连续追加 start / end 两个标记，同时另有多条连接不停地
// 往这个列表塞其他元素。只要 EXEC 具备原子性，start 与 end 在最终列表里
// 就必然相邻；一旦有别的命令插进事务中间，二者之间就会夹上别的元素。
func TestTransactionIsAtomicUnderConcurrentWrites(t *testing.T) {
	m := newTxManager(t)

	const (
		transactions = 60
		writers      = 6
	)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := newTxSession(t, m, "t")
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				sess.send("RPUSH", "log", fmt.Sprintf("noise-%d-%d", id, i))
			}
		}(w)
	}

	txSess := newTxSession(t, m, "t")
	for i := 0; i < transactions; i++ {
		txSess.send("MULTI")
		txSess.send("RPUSH", "log", fmt.Sprintf("start-%d", i))
		txSess.send("RPUSH", "log", fmt.Sprintf("end-%d", i))
		if r := txSess.send("EXEC"); r.items[0] != "*2" {
			t.Fatalf("第 %d 个事务未正常执行：%v", i, r.items)
		}
	}
	close(stop)
	wg.Wait()

	tenant, _ := m.GetTenant("t")
	tenant.mu.RLock()
	items := mustList(tenant.GetDB(0), "log").ToSlice()
	tenant.mu.RUnlock()

	positions := make(map[string]int, len(items))
	for i, v := range items {
		positions[v] = i
	}
	for i := 0; i < transactions; i++ {
		start, ok1 := positions[fmt.Sprintf("start-%d", i)]
		end, ok2 := positions[fmt.Sprintf("end-%d", i)]
		if !ok1 || !ok2 {
			t.Fatalf("第 %d 个事务的标记缺失", i)
		}
		if end != start+1 {
			t.Fatalf("第 %d 个事务不是原子的：start 在 %d，end 在 %d，中间夹了 %q",
				i, start, end, items[start+1])
		}
	}
}

// TestCommandTableMatchesRouter 校验命令元信息表与 routeCommand 的分支一一对应。
//
// 两处不同步会造成静默故障：表里多了，MULTI 能入队但执行时报未知命令；
// 表里少了，该命令无法在事务中使用，而且不会被计入 TPS 与 AOF。
// 这里直接解析 server.go 的语法树取出 switch 分支，避免靠人工同步。
func TestCommandTableMatchesRouter(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "server.go", nil, 0)
	if err != nil {
		t.Fatalf("解析 server.go 失败: %v", err)
	}

	routed := make(map[string]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		fn, ok := n.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "routeCommand" {
			return true
		}
		ast.Inspect(fn.Body, func(inner ast.Node) bool {
			clause, ok := inner.(*ast.CaseClause)
			if !ok {
				return true
			}
			for _, expr := range clause.List {
				lit, ok := expr.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				name, err := strconv.Unquote(lit.Value)
				if err == nil {
					routed[name] = true
				}
			}
			return true
		})
		return false
	})

	if len(routed) == 0 {
		t.Fatal("没能从 routeCommand 中解析出任何命令，测试本身失效了")
	}

	// 事务控制指令在 dispatch 层处理，不出现在 routeCommand 里
	for name := range commandTable {
		if isTransactionCommand(name) || name == "AUTH" || name == "HELLO" {
			continue
		}
		if !routed[name] {
			t.Errorf("命令表里有 %s，但 routeCommand 没有对应分支", name)
		}
	}
	for name := range routed {
		if _, ok := commandTable[name]; !ok {
			t.Errorf("routeCommand 处理了 %s，但命令表里没有登记"+
				"（该命令将无法在 MULTI 中使用，也不会被计入 TPS 与 AOF）", name)
		}
	}
}

// TestCommandTableArity 抽查几条命令的参数个数约束。
func TestCommandTableArity(t *testing.T) {
	cases := []struct {
		cmd   string
		n     int
		valid bool
	}{
		{"GET", 1, true},
		{"GET", 0, false},
		{"GET", 2, false},
		{"SET", 2, true},
		{"SET", 6, true}, // SET k v EX 10 NX
		{"SET", 1, false},
		{"DEL", 1, true},
		{"DEL", 50, true},
		{"PING", 0, true},
		{"PING", 2, false},
	}
	for _, tc := range cases {
		spec, ok := lookupCommand(tc.cmd)
		if !ok {
			t.Fatalf("命令表缺少 %s", tc.cmd)
		}
		if got := spec.checkArity(tc.n); got != tc.valid {
			t.Errorf("%s 接受 %d 个参数：期望 %v，实际 %v", tc.cmd, tc.n, tc.valid, got)
		}
	}
}
