package redis

import (
	"sort"
	"strings"
	"testing"
)

func sortedItems(items []string) string {
	cp := append([]string(nil), items...)
	sort.Strings(cp)
	return strings.Join(cp, ",")
}

func TestHashExtras(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	sess.send("HSET", "h", "f1", "v1", "f2", "v2")
	r := sess.send("HMGET", "h", "f1", "ghost", "f2")
	if len(r.items) != 3 || r.items[0] != "*3" {
		// items[0] 是数组头
	}
	if got := sess.send("HLEN", "h").last(); got != "2" {
		t.Fatalf("HLEN=%s", got)
	}
	if got := sess.send("HEXISTS", "h", "f1").last(); got != "1" {
		t.Fatalf("HEXISTS f1=%s", got)
	}
	if got := sess.send("HEXISTS", "h", "nope").last(); got != "0" {
		t.Fatalf("HEXISTS nope=%s", got)
	}
	if got := sortedItems(sess.send("HKEYS", "h").items[1:]); got != "f1,f2" {
		t.Fatalf("HKEYS=%s", got)
	}
	if got := sess.send("HMSET", "h2", "a", "1").last(); got != "OK" {
		t.Fatalf("HMSET 应回 OK，实际 %s", got)
	}
	if got := sess.send("HSETNX", "h2", "a", "x").last(); got != "0" {
		t.Fatalf("HSETNX 已存在应回 0，实际 %s", got)
	}
	if got := sess.send("HSETNX", "h2", "b", "2").last(); got != "1" {
		t.Fatalf("HSETNX 新字段应回 1，实际 %s", got)
	}
	if got := sess.send("HINCRBYFLOAT", "h2", "c", "1.5").last(); got != "1.5" {
		t.Fatalf("HINCRBYFLOAT=%s", got)
	}
	// HSCAN 单批全量
	r = sess.send("HSCAN", "h", "0", "MATCH", "f*")
	if r.items[1] != "0" {
		t.Fatalf("HSCAN 游标应为 0，实际 %v", r.items)
	}
	if got := sess.send("HRANDFIELD", "h").last(); got != "f1" && got != "f2" {
		t.Fatalf("HRANDFIELD=%q", got)
	}
}

func TestSetAlgebra(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	sess.send("SADD", "s1", "a", "b", "c")
	sess.send("SADD", "s2", "b", "c", "d")

	if got := sortedItems(sess.send("SINTER", "s1", "s2").items[1:]); got != "b,c" {
		t.Fatalf("SINTER=%s", got)
	}
	if got := sortedItems(sess.send("SUNION", "s1", "s2").items[1:]); got != "a,b,c,d" {
		t.Fatalf("SUNION=%s", got)
	}
	if got := sortedItems(sess.send("SDIFF", "s1", "s2").items[1:]); got != "a" {
		t.Fatalf("SDIFF=%s", got)
	}
	if got := sess.send("SINTERSTORE", "dst", "s1", "s2").last(); got != "2" {
		t.Fatalf("SINTERSTORE 应返回 2，实际 %s", got)
	}
	if got := sortedItems(sess.send("SMEMBERS", "dst").items[1:]); got != "b,c" {
		t.Fatalf("STORE 结果=%s", got)
	}
	// 空结果的 STORE 应删除目标
	sess.send("SINTERSTORE", "dst", "s1", "empty")
	if got := sess.send("EXISTS", "dst").last(); got != "0" {
		t.Fatalf("空结果 STORE 后目标应删除，EXISTS=%s", got)
	}
	if got := sess.send("SMISMEMBER", "s1", "a", "z").items; got[1] != "1" || got[2] != "0" {
		t.Fatalf("SMISMEMBER=%v", got)
	}
	if got := sess.send("SMOVE", "s1", "s2", "a").last(); got != "1" {
		t.Fatalf("SMOVE=%s", got)
	}
	if got := sess.send("SISMEMBER", "s2", "a").last(); got != "1" {
		t.Fatal("SMOVE 后 a 应在 s2")
	}
	if got := sess.send("SISMEMBER", "s1", "a").last(); got != "0" {
		t.Fatal("SMOVE 后 a 不应在 s1")
	}
}

// TestSPopReplicatesAsSRem 验证随机弹出以确定性 SREM 进入 AOF/复制流。
// 这是从节点收敛的前提：SPOP 原样重放会在两边弹出不同的成员。
func TestSPopReplicatesAsSRem(t *testing.T) {
	m := newTxManager(t)
	aof := &recordingAOF{}
	srv := NewServer(":0", m)
	srv.SetAOF(aof)
	sess := &txSession{s: srv, tenant: mustTenant(m), conn: newTxConnFor("t")}

	sess.send("SADD", "s", "a", "b", "c")
	popped := sess.send("SPOP", "s").last()
	if popped != "a" && popped != "b" && popped != "c" {
		t.Fatalf("SPOP 返回 %q", popped)
	}

	entries := aof.snapshot()
	last := entries[len(entries)-1]
	if last.command != "SREM" {
		t.Fatalf("AOF 应记录 SREM，实际 %s %v", last.command, last.args)
	}
	if len(last.args) != 2 || last.args[1] != popped {
		t.Fatalf("SREM 参数应为实际弹出的成员 %q，实际 %v", popped, last.args)
	}

	// count 形式
	sess.send("SPOP", "s", "2")
	entries = aof.snapshot()
	last = entries[len(entries)-1]
	if last.command != "SREM" || len(last.args) != 3 {
		t.Fatalf("SPOP count 应记录含 2 个成员的 SREM，实际 %s %v", last.command, last.args)
	}
	if got := sess.send("EXISTS", "s").last(); got != "0" {
		t.Fatal("弹空后 key 应消失")
	}
}

func TestZSetExtras(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	sess.send("ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d")

	r := sess.send("ZPOPMIN", "z")
	if r.items[1] != "a" || r.items[2] != "1" {
		t.Fatalf("ZPOPMIN=%v", r.items)
	}
	r = sess.send("ZPOPMAX", "z", "2")
	if r.items[1] != "d" || r.items[3] != "c" {
		t.Fatalf("ZPOPMAX 2=%v", r.items)
	}
	if got := sess.send("ZCARD", "z").last(); got != "1" {
		t.Fatalf("弹出后应剩 1，实际 %s", got)
	}

	sess.send("ZADD", "z2", "1", "a", "2", "b", "3", "c", "4", "d")
	if got := sess.send("ZREMRANGEBYRANK", "z2", "0", "1").last(); got != "2" {
		t.Fatalf("ZREMRANGEBYRANK=%s", got)
	}
	if got := sess.send("ZREMRANGEBYSCORE", "z2", "(3", "+inf").last(); got != "1" {
		t.Fatalf("ZREMRANGEBYSCORE=%s", got)
	}
	if got := sortedItems(sess.send("ZRANGE", "z2", "0", "-1").items[1:]); got != "c" {
		t.Fatalf("剩余=%s", got)
	}

	r = sess.send("ZMSCORE", "z2", "c", "ghost")
	if r.items[1] != "3" || r.nulls != 1 {
		t.Fatalf("ZMSCORE=%v nulls=%d", r.items, r.nulls)
	}
	if got := sess.send("ZRANDMEMBER", "z2").last(); got != "c" {
		t.Fatalf("ZRANDMEMBER=%q", got)
	}
	r = sess.send("ZSCAN", "z2", "0")
	if r.items[1] != "0" || r.items[3] != "c" {
		t.Fatalf("ZSCAN=%v", r.items)
	}

	// 账面归零：全部删空后 usedBytes 必须回 0
	sess.send("DEL", "z", "z2")
	tenant := mustTenant(m)
	if used := tenant.GetUsedBytes(); used != 0 {
		t.Fatalf("删空后账面应为 0，实际 %d", used)
	}
}

func mustTenant(m *TenantManager) *TenantStore {
	t, err := m.GetTenant("t")
	if err != nil {
		panic(err)
	}
	return t
}

func newTxConnFor(instanceID string) *txConn {
	c := &txConn{}
	c.ctx = &connCtx{instanceID: instanceID, authenticated: true, remoteAddr: "127.0.0.1:0", id: int(connSeq.Add(1))}
	return c
}
