package redis

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// blockSession 是一条独立连接，阻塞命令会占住调用它的 goroutine，
// 因此每个并发角色都要有自己的 session。
func blockSession(t *testing.T, m *TenantManager, srv *Server) *txSession {
	t.Helper()
	tenant, err := m.GetTenant("t")
	if err != nil {
		t.Fatal(err)
	}
	c := &txConn{}
	c.ctx = &connCtx{instanceID: "t", authenticated: true, remoteAddr: "127.0.0.1:0", id: int(connSeq.Add(1))}
	return &txSession{s: srv, tenant: tenant, conn: c}
}

func TestBlockingPopReturnsImmediatelyWhenDataExists(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)

	sess.send("RPUSH", "q", "ready")
	started := time.Now()
	r := sess.send("BLPOP", "q", "5")
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("已有数据时不应等待，实际耗时 %v", elapsed)
	}
	if strings.Join(r.items, ",") != "*2,q,ready" {
		t.Fatalf("应返回 [q ready]，实际 %v", r.items)
	}
}

func TestBlockingPopWakesOnPush(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	consumer := blockSession(t, m, srv)
	producer := blockSession(t, m, srv)

	done := make(chan []string, 1)
	go func() {
		done <- consumer.send("BLPOP", "q", "5").items
	}()

	// 给消费者足够时间进入阻塞
	time.Sleep(100 * time.Millisecond)
	producer.send("RPUSH", "q", "delivered")

	select {
	case items := <-done:
		if strings.Join(items, ",") != "*2,q,delivered" {
			t.Fatalf("应收到 [q delivered]，实际 %v", items)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("被阻塞的客户端没有被唤醒")
	}
}

func TestBlockingPopTimeout(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)

	started := time.Now()
	r := sess.send("BLPOP", "empty", "0.2")
	elapsed := time.Since(started)

	if elapsed < 150*time.Millisecond {
		t.Fatalf("超时过早返回：%v", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("超时过晚返回：%v", elapsed)
	}
	if len(r.items) != 1 || r.items[0] != "*-1" {
		t.Fatalf("超时应返回空数组，实际 %v", r.items)
	}
}

func TestBlockingPopChecksKeysInOrder(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)

	sess.send("RPUSH", "second", "from-second")
	sess.send("RPUSH", "third", "from-third")

	// first 为空，应命中 second 而不是 third
	r := sess.send("BLPOP", "first", "second", "third", "1")
	if strings.Join(r.items, ",") != "*2,second,from-second" {
		t.Fatalf("应按参数顺序取第一个非空列表，实际 %v", r.items)
	}
}

// TestBlockingPopFIFOOrder 验证先阻塞的客户端先拿到元素。
func TestBlockingPopFIFOOrder(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	producer := blockSession(t, m, srv)

	const consumers = 4
	got := make([]chan string, consumers)
	for i := 0; i < consumers; i++ {
		got[i] = make(chan string, 1)
		sess := blockSession(t, m, srv)
		go func(ch chan string) {
			r := sess.send("BLPOP", "q", "5")
			if len(r.items) >= 3 {
				ch <- r.items[2]
			} else {
				ch <- "<timeout>"
			}
		}(got[i])
		// 逐个进入阻塞，确保注册顺序确定
		time.Sleep(60 * time.Millisecond)
	}

	for i := 0; i < consumers; i++ {
		producer.send("RPUSH", "q", fmt.Sprintf("item-%d", i))
		time.Sleep(60 * time.Millisecond)
	}

	for i := 0; i < consumers; i++ {
		select {
		case v := <-got[i]:
			if v != fmt.Sprintf("item-%d", i) {
				t.Fatalf("第 %d 个进入阻塞的客户端应拿到 item-%d，实际 %q", i, i, v)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("第 %d 个客户端没拿到元素", i)
		}
	}
}

// TestBlockingPopNoLostWakeup 是本次改动最关键的一条用例。
//
// 「判空」与「注册等待者」必须在同一个临界区内完成。若两者之间存在缝隙，
// 恰好落在缝隙里的那次 RPUSH 就不会唤醒任何人，客户端会一直等到超时——
// 数据已经到了却收不到，是典型的静默故障。这里用高频交错来撞这个缝隙。
func TestBlockingPopNoLostWakeup(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)

	const rounds = 200
	received := make(chan string, rounds)
	// consumed 用于给生产者踩点：只有上一个元素被取走后才压入下一个，
	// 这样每次 RPUSH 都恰好落在消费者「判空 → 注册」的窗口附近。
	// 若两者不在同一个临界区内，这个窗口就是丢唤醒的入口。
	consumed := make(chan struct{}, 1)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sess := blockSession(t, m, srv)
		for i := 0; i < rounds; i++ {
			// 超时设短：一旦丢唤醒，这里拿到的是空数组而不是元素
			r := sess.send("BLPOP", "q", "1")
			if len(r.items) >= 3 {
				received <- r.items[2]
			} else {
				received <- "<lost>"
			}
			consumed <- struct{}{}
		}
	}()

	producer := blockSession(t, m, srv)
	for i := 0; i < rounds; i++ {
		producer.send("RPUSH", "q", fmt.Sprintf("v%d", i))
		select {
		case <-consumed:
		case <-time.After(3 * time.Second):
			t.Fatalf("第 %d 轮：元素已入列但消费者没有取到", i)
		}
	}
	wg.Wait()
	close(received)

	seen := 0
	for v := range received {
		if v == "<lost>" {
			t.Fatalf("第 %d 轮丢失唤醒：元素已入列但客户端等到了超时", seen)
		}
		if want := fmt.Sprintf("v%d", seen); v != want {
			t.Fatalf("第 %d 轮取到 %q，期望 %q", seen, v, want)
		}
		seen++
	}
	if seen != rounds {
		t.Fatalf("应收到 %d 个元素，实际 %d 个", rounds, seen)
	}
}

// TestBlockingDoesNotStallTransactions 验证阻塞期间事务屏障被释放。
//
// 若 BLPOP 在等待时仍握着屏障读锁，同租户的任何 EXEC 都会被卡到 BLPOP 超时，
// 一个空队列的消费者就能让整个租户的事务停摆。
func TestBlockingDoesNotStallTransactions(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)

	blocked := make(chan struct{})
	go func() {
		sess := blockSession(t, m, srv)
		close(blocked)
		sess.send("BLPOP", "never", "3")
	}()
	<-blocked
	time.Sleep(150 * time.Millisecond) // 确保已进入阻塞

	txSess := blockSession(t, m, srv)
	done := make(chan []string, 1)
	go func() {
		txSess.send("MULTI")
		txSess.send("SET", "k", "v")
		done <- txSess.send("EXEC").items
	}()

	select {
	case items := <-done:
		if len(items) == 0 || items[0] != "*1" {
			t.Fatalf("EXEC 应正常完成，实际 %v", items)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("EXEC 被阻塞中的 BLPOP 卡住了——等待期间没有释放事务屏障")
	}
}

// TestBlockingInsideMultiDoesNotBlock 验证事务内的阻塞命令退化成非阻塞版本。
func TestBlockingInsideMultiDoesNotBlock(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)

	sess.send("MULTI")
	sess.send("BLPOP", "empty", "0")

	done := make(chan []string, 1)
	go func() { done <- sess.send("EXEC").items }()

	select {
	case items := <-done:
		// 队列为空，应立刻返回空结果而不是永久阻塞
		if len(items) == 0 || items[0] != "*1" {
			t.Fatalf("EXEC 应返回 1 个结果，实际 %v", items)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("事务内的 BLPOP 阻塞了，整个事务被卡住")
	}
}

func TestBlockingMoveCommands(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)
	producer := blockSession(t, m, srv)

	sess.send("RPUSH", "src", "a", "b")
	if got := sess.send("BRPOPLPUSH", "src", "dst", "1").last(); got != "b" {
		t.Fatalf("BRPOPLPUSH 应返回 b，实际 %q", got)
	}
	if got := strings.Join(sess.send("LRANGE", "dst", "0", "-1").items, ","); got != "*1,b" {
		t.Fatalf("dst 应为 [b]，实际 %q", got)
	}
	if got := sess.send("BLMOVE", "src", "dst", "LEFT", "RIGHT", "1").last(); got != "a" {
		t.Fatalf("BLMOVE 应返回 a，实际 %q", got)
	}

	// 源为空时应阻塞，直到有元素压入
	done := make(chan string, 1)
	go func() { done <- blockSession(t, m, srv).send("BLMOVE", "src", "dst", "LEFT", "RIGHT", "5").last() }()
	time.Sleep(100 * time.Millisecond)
	producer.send("RPUSH", "src", "late")

	select {
	case v := <-done:
		if v != "late" {
			t.Fatalf("BLMOVE 应收到 late，实际 %q", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("BLMOVE 没有被唤醒")
	}
}

// TestBlockingMoveWakesWaiterOnDestination 验证搬运产生的入列也会唤醒等待者。
func TestBlockingMoveWakesWaiterOnDestination(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)

	done := make(chan string, 1)
	go func() {
		r := blockSession(t, m, srv).send("BLPOP", "dst", "5")
		if len(r.items) >= 3 {
			done <- r.items[2]
		} else {
			done <- "<timeout>"
		}
	}()
	time.Sleep(100 * time.Millisecond)

	mover := blockSession(t, m, srv)
	mover.send("RPUSH", "src", "moved")
	mover.send("LMOVE", "src", "dst", "LEFT", "RIGHT")

	select {
	case v := <-done:
		if v != "moved" {
			t.Fatalf("应收到 moved，实际 %q", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("LMOVE 写入目的列表后没有唤醒等待者")
	}
}

func TestBlockingCommandErrors(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)
	sess := blockSession(t, m, srv)
	sess.send("SET", "str", "v")

	if r := sess.send("BLPOP", "str", "1"); r.errs == nil || r.errs[0] != ErrMsgWrongType {
		t.Fatalf("对 string 执行 BLPOP 应返回 WRONGTYPE，实际 %v", r.items)
	}
	if r := sess.send("BLPOP", "q", "notanumber"); len(r.errs) == 0 ||
		!strings.Contains(r.errs[0], "timeout is not a float") {
		t.Fatalf("非法超时应报错，实际 %v", r.items)
	}
	if r := sess.send("BLPOP", "q", "-1"); len(r.errs) == 0 {
		t.Fatalf("负数超时应报错，实际 %v", r.items)
	}
}

// TestBlockingWakesOnShutdown 验证停机时被阻塞的客户端会被放行，
// 否则优雅停机要等到所有 BLPOP 各自超时。
func TestBlockingWakesOnShutdown(t *testing.T) {
	m := newTxManager(t)
	srv := NewServer(":0", m)

	done := make(chan struct{})
	go func() {
		blockSession(t, m, srv).send("BLPOP", "never", "0") // 无限等待
		close(done)
	}()
	time.Sleep(150 * time.Millisecond)

	_ = srv.Stop()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("停机没有唤醒被阻塞的客户端")
	}
}

// TestBlockingPopRecordedAsNonBlockingInAOF 验证 AOF 里记录的是 LPOP 而非 BLPOP。
// 原样记下 BLPOP 的话，重放时会在空列表上无限等待，服务直接起不来。
func TestBlockingPopRecordedAsNonBlockingInAOF(t *testing.T) {
	m := newTxManager(t)
	aof := &recordingAOF{}
	srv := NewServer(":0", m)
	srv.SetAOF(aof)

	sess := blockSession(t, m, srv)
	sess.send("RPUSH", "q", "v")
	sess.send("BLPOP", "q", "1")

	var names []string
	for _, e := range aof.snapshot() {
		names = append(names, e.command)
	}
	if strings.Join(names, ",") != "RPUSH,LPOP" {
		t.Fatalf("AOF 应记录 RPUSH,LPOP，实际 %v", names)
	}

	// 重放必须能还原状态且不阻塞
	replayed := NewTenantManager()
	defer replayed.Close()
	if err := replayed.CreateTenant("t", "p", 1<<30, 1<<24, 1<<24); err != nil {
		t.Fatal(err)
	}
	replayDone := make(chan error, 1)
	go func() {
		for _, e := range aof.snapshot() {
			if err := ReplayCommand(replayed, e.instanceID, e.db, e.command, e.args); err != nil {
				replayDone <- err
				return
			}
		}
		replayDone <- nil
	}()

	select {
	case err := <-replayDone:
		if err != nil {
			t.Fatalf("重放失败: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("重放被阻塞了——AOF 里记的是阻塞形式的命令")
	}

	tenant, _ := replayed.GetTenant("t")
	if n := tenant.GetDB(0).GetKeyCount(); n != 0 {
		t.Fatalf("重放后队列应为空，实际还有 %d 个 key", n)
	}
}
