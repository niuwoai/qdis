package redis

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// 走完整分发和 RESP 编码路径，区分简单字符串、二进制字符串和数组长度。
func checkTxFrame(t *testing.T, sess *txSession, want string, cmd ...string) {
	t.Helper()
	out := &bufferConn{base: sess.conn}
	sess.s.dispatch(out, makeCommand(cmd...))
	if got := string(out.take()); got != want {
		t.Fatalf("%q 回复 %q，期望 %q", cmd, got, want)
	}
}

func TestTransactionSelectPingOrder(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", proto), func(t *testing.T) {
			m := newTxManager(t)
			sess := newTxSession(t, m, "t")
			getConnCtx(sess.conn).proto = proto
			log := &recordingAOF{}
			sess.s.SetAOF(log)
			checkTxFrame(t, sess, "+OK\r\n", "MULTI")
			for _, cmd := range [][]string{
				{"SET", "a", "first"}, {"pINg"}, {"seLECT", "1"},
				{"SET", "a", "second"}, {"PING", "\x00\xff"}, {"GET", "a"},
			} {
				checkTxFrame(t, sess, "+QUEUED\r\n", cmd...)
			}
			if getSelectedDB(sess.conn) != 0 || len(log.snapshot()) != 0 {
				t.Fatal("入队期间已切库或写入 AOF")
			}
			checkTxFrame(t, sess, "*6\r\n+OK\r\n+PONG\r\n+OK\r\n+OK\r\n$2\r\n\x00\xff\r\n$6\r\nsecond\r\n", "EXEC")
			checkTxFrame(t, sess, "$6\r\nsecond\r\n", "GET", "a")
			checkTxFrame(t, newTxSession(t, m, "t"), "$5\r\nfirst\r\n", "GET", "a")
			// 回放后两个库仍各有自己的值，连接命令不产生写效果。
			replayed := newTxManager(t)
			for _, e := range log.snapshot() {
				if err := ReplayCommand(replayed, e.instanceID, e.db, e.command, e.args); err != nil {
					t.Fatal(err)
				}
			}
			probe := newTxSession(t, replayed, "t")
			checkTxFrame(t, probe, "$5\r\nfirst\r\n", "GET", "a")
			checkTxFrame(t, probe, "+OK\r\n", "SELECT", "1")
			checkTxFrame(t, probe, "$6\r\nsecond\r\n", "GET", "a")
		})
	}
}

func TestTransactionDiscardAndQueueErrorsKeepDatabase(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  []string
	}{
		{"DISCARD", nil},
		{"SELECT 缺少参数", []string{"SELECT"}},
		{"SELECT 参数过多", []string{"SELECT", "1", "2"}},
		{"PING 参数过多", []string{"PING", "a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := newTxSession(t, newTxManager(t), "t")
			checkTxFrame(t, sess, "+OK\r\n", "SELECT", "2")
			checkTxFrame(t, sess, "+OK\r\n", "MULTI")
			checkTxFrame(t, sess, "+QUEUED\r\n", "SELECT", "1")
			checkTxFrame(t, sess, "+QUEUED\r\n", "SET", "k", "v")
			if tc.bad == nil {
				checkTxFrame(t, sess, "+OK\r\n", "DISCARD")
			} else {
				checkTxFrame(t, sess, "-"+errWrongArgs(tc.bad[0])+"\r\n", tc.bad...)
				checkTxFrame(t, sess, "-EXECABORT Transaction discarded because of previous errors.\r\n", "EXEC")
			}
			if getSelectedDB(sess.conn) != 2 || sess.tenant.GetDB(1).KeyExists("k") || sess.tenant.GetDB(2).KeyExists("k") {
				t.Fatal("作废的事务改变了数据库或写入了键")
			}
			checkTxFrame(t, sess, "+PONG\r\n", "PING")
		})
	}
}

func TestTransactionInvalidSelectIsRuntimeError(t *testing.T) {
	for _, tc := range []struct{ index, msg string }{
		{"-1", "ERR DB index is out of range"},
		{strconv.Itoa(NumDBs), "ERR DB index is out of range"},
		{"a", "ERR invalid DB index"}, {"01", "ERR invalid DB index"},
		{"+1", "ERR invalid DB index"}, {"-0", "ERR invalid DB index"},
	} {
		t.Run(tc.index, func(t *testing.T) {
			sess := newTxSession(t, newTxManager(t), "t")
			checkTxFrame(t, sess, "+OK\r\n", "MULTI")
			checkTxFrame(t, sess, "+QUEUED\r\n", "SELECT", "2")
			checkTxFrame(t, sess, "+QUEUED\r\n", "SELECT", tc.index)
			checkTxFrame(t, sess, "+QUEUED\r\n", "SET", "k", "v")
			checkTxFrame(t, sess, "*3\r\n+OK\r\n-"+tc.msg+"\r\n+OK\r\n", "EXEC")
			if getSelectedDB(sess.conn) != 2 || !sess.tenant.GetDB(2).KeyExists("k") {
				t.Fatal("无效的 SELECT 改变了后续命令所用的库")
			}
		})
	}
}

func TestTransactionReplicaRejectsQueuedWrites(t *testing.T) {
	old := ReplicaMode.Swap(false)
	t.Cleanup(func() { ReplicaMode.Store(old) })
	sess := newTxSession(t, newTxManager(t), "t")
	sess.send("RPUSH", "q", "1")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	ReplicaMode.Store(true)
	for _, cmd := range [][]string{
		{"SET", "k", "v"}, {"BLPOP", "q", "0"}, {"EVAL", "return redis.call('del','q')", "0"},
		{"SORT", "q", "STORE", "dst"}, {"SORT", "q", "STORE", ""}, {"FLUSHDB"},
	} {
		t.Run(strings.Join(cmd, " "), func(t *testing.T) {
			checkTxFrame(t, sess, "+OK\r\n", "MULTI")
			checkTxFrame(t, sess, "+QUEUED\r\n", "SELECT", "1")
			checkTxFrame(t, sess, "-READONLY You can't write against a read only replica.\r\n", cmd...)
			checkTxFrame(t, sess, "-EXECABORT Transaction discarded because of previous errors.\r\n", "EXEC")
			if getSelectedDB(sess.conn) != 0 || len(log.snapshot()) != 0 {
				t.Fatal("被拒绝的命令不应导致切库或日志追加")
			}
		})
	}
	checkTxFrame(t, sess, "+OK\r\n", "MULTI")
	checkTxFrame(t, sess, "+QUEUED\r\n", "SORT", "q")
	checkTxFrame(t, sess, "+QUEUED\r\n", "PING")
	checkTxFrame(t, sess, "*2\r\n*1\r\n$1\r\n1\r\n+PONG\r\n", "EXEC")
}

func TestTransactionReplicaRecheckBeforeExec(t *testing.T) {
	old := ReplicaMode.Swap(false)
	t.Cleanup(func() { ReplicaMode.Store(old) })
	sess := newTxSession(t, newTxManager(t), "t")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	sess.send("WATCH", "k")
	sess.send("MULTI")
	checkTxFrame(t, sess, "+QUEUED\r\n", "SELECT", "1")
	checkTxFrame(t, sess, "+QUEUED\r\n", "SET", "k", "v")
	ReplicaMode.Store(true)
	checkTxFrame(t, sess, "-READONLY You can't write against a read only replica.\r\n", "EXEC")
	if getSelectedDB(sess.conn) != 0 || sess.tenant.GetDB(1).KeyExists("k") || len(log.snapshot()) != 0 || sess.tenant.watch.active.Load() != 0 {
		t.Fatal("角色切换后的 EXEC 有副作用或未清理 WATCH")
	}
	checkTxFrame(t, sess, "-ERR EXEC without MULTI\r\n", "EXEC")
}

// 不启动后台回收，让测试精确控制物理删除发生的时机。
func newWatchExpiryManager(t *testing.T) *TenantManager {
	t.Helper()
	m := newTenantManager(t.TempDir(), false)
	t.Cleanup(m.Close)
	if err := m.CreateTenant("t", "", 1<<20, 0, 0); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestWatchExpiryAcrossDatabases(t *testing.T) {
	for _, phase := range []string{"未回收", "主动回收", "惰性回收", "重复监视"} {
		t.Run(phase, func(t *testing.T) {
			sess := newTxSession(t, newWatchExpiryManager(t), "t")
			db := sess.tenant.GetDB(1)
			synctest.Test(t, func(t *testing.T) {
				sess.send("SELECT", "1")
				checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v", "PX", "50")
				checkTxFrame(t, sess, "+OK\r\n", "WATCH", "k", "k")
				if sess.tenant.watch.active.Load() != 1 {
					t.Fatal("重复 WATCH 未去重")
				}
				time.Sleep(time.Second)
				switch phase {
				case "主动回收":
					db.collectExpired()
				case "惰性回收":
					sess.tenant.mu.Lock()
					db.expireIfNeededUnsafe("k")
					sess.tenant.mu.Unlock()
				case "重复监视":
					checkTxFrame(t, sess, "+OK\r\n", "WATCH", "k")
				case "未回收":
					if !db.KeyExists("k") {
						t.Fatal("键在 EXEC 前已被物理回收")
					}
				}
				sess.send("SELECT", "0")
				sess.send("MULTI")
				sess.send("SET", "result", "v")
				if got := sess.send("EXEC"); got.nulls != 1 || sess.tenant.GetDB(0).KeyExists("result") || sess.tenant.watch.active.Load() != 0 {
					t.Fatalf("过期后事务应中止并释放监视，实际回复 %v", got.items)
				}
			})
		})
	}
}

func TestWatchAlreadyExpiredKey(t *testing.T) {
	for _, recreate := range []bool{false, true} {
		t.Run(fmt.Sprintf("重建=%t", recreate), func(t *testing.T) {
			m := newWatchExpiryManager(t)
			sess, other := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "old", "PXAT", "1")
			checkTxFrame(t, sess, "+OK\r\n", "WATCH", "k")
			sess.tenant.GetDB(0).collectExpired()
			if recreate {
				other.send("SET", "k", "new")
				other.send("DEL", "k")
			}
			sess.send("MULTI")
			sess.send("SET", "result", "v")
			got := sess.send("EXEC")
			if (got.nulls == 1) != recreate || sess.tenant.GetDB(0).KeyExists("result") == recreate {
				t.Fatalf("WATCH 时已过期的键应视为缺失，回复 %v", got.items)
			}
		})
	}
}

func TestWatchReplicaKeepsExpiredHistory(t *testing.T) {
	old := ReplicaMode.Swap(false)
	t.Cleanup(func() { ReplicaMode.Store(old) })
	sess := newTxSession(t, newWatchExpiryManager(t), "t")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "old", "PXAT", "1")
	ReplicaMode.Store(true)
	checkTxFrame(t, sess, "+OK\r\n", "WATCH", "k")
	checkTxFrame(t, sess, "+OK\r\n", "MULTI")
	checkTxFrame(t, sess, "+QUEUED\r\n", "GET", "k")
	checkTxFrame(t, sess, "*1\r\n$-1\r\n", "EXEC")
	if !sess.tenant.GetDB(0).KeyExists("k") {
		t.Fatal("副本 WATCH 提前删除了历史回放可能需要的键")
	}
}

func TestWatchFlushScope(t *testing.T) {
	for _, tc := range []struct {
		name, command, db string
		exists, abort     bool
	}{
		{"清理当前库", "FLUSHDB", "0", true, true},
		{"清理其他库", "FLUSHDB", "1", true, false},
		{"清理全部库", "FLUSHALL", "1", true, true},
		{"当前库缺失键", "FLUSHDB", "0", false, false},
		{"全部库缺失键", "FLUSHALL", "1", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTxManager(t)
			observer, writer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			if tc.exists {
				observer.send("SET", "k", "v")
			}
			observer.send("WATCH", "k")
			observer.send("MULTI")
			observer.send("SET", "result", "v")
			writer.send("SELECT", tc.db)
			writer.send("SET", "other", "v")
			checkTxFrame(t, writer, "+OK\r\n", tc.command)
			if got := observer.send("EXEC"); (got.nulls == 1) != tc.abort || observer.tenant.GetDB(0).KeyExists("result") == tc.abort {
				t.Fatalf("%s 后 WATCH 失效范围错误，收到 %v", tc.command, got.items)
			}
		})
	}
}

func TestWatchMoveAcrossDatabases(t *testing.T) {
	m := newTxManager(t)
	writer := newTxSession(t, m, "t")
	checkTxFrame(t, writer, "+OK\r\n", "SET", "k", "v")
	var sessions []*txSession
	for _, db := range []string{"0", "1", "2"} {
		observer := newTxSession(t, m, "t")
		observer.send("SELECT", db)
		observer.send("WATCH", "k")
		observer.send("MULTI")
		observer.send("SET", "result", "v")
		sessions = append(sessions, observer)
	}
	// 往返移动后键的存在性与最初一致，必须依靠实际变更通知使事务中止。
	checkTxFrame(t, writer, ":1\r\n", "MOVE", "k", "1")
	writer.send("SELECT", "1")
	checkTxFrame(t, writer, ":1\r\n", "MOVE", "k", "0")
	for db, observer := range sessions {
		abort := db != 2
		if got := observer.send("EXEC"); (got.nulls == 1) != abort || observer.tenant.GetDB(db).KeyExists("result") == abort {
			t.Fatalf("MOVE 后库 %d 的 WATCH 判定错误，回复 %v", db, got.items)
		}
	}
}

func TestWatchDeleteOnlyChangedKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []string
	}{
		{"mixed", []string{"DEL", "missing", "present", "present"}},
		{"mixed unlink", []string{"UNLINK", "present", "missing"}},
		{"empty", []string{"DEL", "missing"}},
		{"empty getdel", []string{"GETDEL", "missing"}},
		{"script", []string{"EVAL", `return redis.call('DEL','missing','present')`, "0"}},
	} {
		for _, multi := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/multi=%t", tc.name, multi), func(t *testing.T) {
				m := newTxManager(t)
				observer, writer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
				writer.send("SET", "present", "value")
				observer.send("WATCH", "missing")
				observer.send("MULTI")
				observer.send("PING")
				log := &recordingAOF{}
				writer.s.SetAOF(log)
				if multi {
					writer.send("MULTI")
				}
				writer.send(tc.cmd...)
				if multi {
					writer.send("EXEC")
				}
				checkTxFrame(t, observer, "*1\r\n+PONG\r\n", "EXEC")
				entries := log.snapshot()
				if strings.HasPrefix(tc.name, "empty") {
					if len(entries) != 0 {
						t.Fatal("未命中的删除不应写入 AOF")
					}
				} else if len(entries) != 1 || !slices.Equal(entries[0].args, []string{"present"}) {
					t.Fatal("应只记录实际删除的键")
				}
			})
		}
	}
}

func TestWatchActualPopAndDelivery(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []string
	}{
		{"list", []string{"LMPOP", "2", "missing", "list", "LEFT"}},
		{"stream", []string{"XREADGROUP", "GROUP", "g", "c", "STREAMS", "stream", ">"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTxManager(t)
			writer := newTxSession(t, m, "t")
			writer.send("RPUSH", "list", "a", "b")
			writer.send("XADD", "stream", "1-0", "field", "value")
			writer.send("XGROUP", "CREATE", "stream", "g", "0")
			hit, miss := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			hit.send("WATCH", tc.name)
			miss.send("WATCH", "missing")
			for _, observer := range []*txSession{hit, miss} {
				observer.send("MULTI")
				observer.send("PING")
			}
			writer.send(tc.cmd...)
			if hit.send("EXEC").nulls != 1 {
				t.Fatal("已命中键的 WATCH 未失效")
			}
			checkTxFrame(t, miss, "*1\r\n+PONG\r\n", "EXEC")
		})
	}
}

func TestWatchSetNXNoop(t *testing.T) {
	for _, inMulti := range []bool{false, true} {
		t.Run(fmt.Sprintf("事务内=%t", inMulti), func(t *testing.T) {
			m := newTxManager(t)
			observer, writer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			observer.send("SET", "k", "old")
			observer.send("WATCH", "k")
			observer.send("MULTI")
			observer.send("GET", "k")
			log := &recordingAOF{}
			writer.s.SetAOF(log)
			if inMulti {
				writer.send("MULTI")
			}
			got := writer.send("SET", "k", "new", "NX")
			if inMulti {
				got = writer.send("EXEC")
			}
			if got.nulls != 1 || len(log.snapshot()) != 0 {
				t.Fatalf("未命中的 SET NX 应返回空且不记日志，实际 %v", got.items)
			}
			if got := observer.send("EXEC"); !slices.Equal(got.items, []string{"*1", "old"}) {
				t.Fatalf("未命中的 SET NX 使 WATCH 失效，实际 %v", got.items)
			}
		})
	}
}
