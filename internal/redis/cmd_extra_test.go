package redis

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestExpireFamilyNormalizedForAOF 是本批最重要的回归：
// EXPIRE/PEXPIRE 此前**原样**写入 AOF，重放（重启或从节点）会以应用时刻
// 重新起算 TTL——本该早已过期的 key 会复活。归一化成 PEXPIREAT 后语义固定。
func TestExpireFamilyNormalizedForAOF(t *testing.T) {
	lo := time.Now().Add(30 * time.Second).UnixMilli()
	cmd, args := normalizeForAOF("EXPIRE", []string{"k", "30"})
	hi := time.Now().Add(30 * time.Second).UnixMilli()
	if cmd != "PEXPIREAT" || len(args) != 2 {
		t.Fatalf("EXPIRE 应改写为 PEXPIREAT，实际 %s %v", cmd, args)
	}
	at, _ := strconv.ParseInt(args[1], 10, 64)
	if at < lo || at > hi {
		t.Fatalf("绝对时刻 %d 不在 [%d,%d]", at, lo, hi)
	}

	cmd, args = normalizeForAOF("PEXPIRE", []string{"k", "5000"})
	if cmd != "PEXPIREAT" {
		t.Fatalf("PEXPIRE 应改写为 PEXPIREAT，实际 %s %v", cmd, args)
	}
	cmd, args = normalizeForAOF("EXPIREAT", []string{"k", "2000000000"})
	if cmd != "PEXPIREAT" || args[1] != "2000000000000" {
		t.Fatalf("EXPIREAT 应换算为毫秒 PEXPIREAT，实际 %s %v", cmd, args)
	}
	cmd, args = normalizeForAOF("GETEX", []string{"k", "EX", "60"})
	if cmd != "GETEX" || args[1] != "PXAT" {
		t.Fatalf("GETEX EX 应改写为 PXAT，实际 %s %v", cmd, args)
	}
	// PERSIST 形式无相对时间，原样保留
	if _, args := normalizeForAOF("GETEX", []string{"k", "PERSIST"}); len(args) != 2 {
		t.Fatalf("GETEX PERSIST 不应被改写，实际 %v", args)
	}
}

func TestExpireFamilySemantics(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "k", "v")

	if r, _ := run(s, tenant, db, "PEXPIRE", "k", "60000"); r != "1" {
		t.Fatalf("PEXPIRE 应返回 1，实际 %s", r)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "59" && ttl != "60" {
		t.Fatalf("TTL 应约 60，实际 %s", ttl)
	}
	// EXPIRETIME / PEXPIRETIME 回读绝对时刻
	et, _ := run(s, tenant, db, "EXPIRETIME", "k")
	sec, _ := strconv.ParseInt(et, 10, 64)
	want := time.Now().Add(60 * time.Second).Unix()
	if sec < want-2 || sec > want+1 {
		t.Fatalf("EXPIRETIME=%d 期望≈%d", sec, want)
	}
	if r, _ := run(s, tenant, db, "PERSIST", "k"); r != "1" {
		t.Fatalf("PERSIST 应返回 1，实际 %s", r)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "-1" {
		t.Fatalf("PERSIST 后 TTL 应为 -1，实际 %s", ttl)
	}
	if r, _ := run(s, tenant, db, "PERSIST", "k"); r != "0" {
		t.Fatalf("重复 PERSIST 应返回 0，实际 %s", r)
	}
	// 过去的时间点 = 立即删除
	run(s, tenant, db, "PEXPIREAT", "k", "1000")
	if _, isNull := run(s, tenant, db, "GET", "k"); !isNull {
		t.Fatal("PEXPIREAT 过去时刻应删除 key")
	}
	if r, _ := run(s, tenant, db, "EXPIRETIME", "nokey"); r != "-2" {
		t.Fatalf("不存在的 key EXPIRETIME 应为 -2，实际 %s", r)
	}
}

func TestRenameSemanticsAndAccounting(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "SET", "short", "value")
	run(s, tenant, db, "EXPIRE", "short", "100")
	if r, _ := run(s, tenant, db, "RENAME", "short", "muchlongername"); r != "OK" {
		t.Fatalf("RENAME 失败: %s", r)
	}
	if _, isNull := run(s, tenant, db, "GET", "short"); !isNull {
		t.Fatal("旧名应消失")
	}
	if v, _ := run(s, tenant, db, "GET", "muchlongername"); v != "value" {
		t.Fatalf("新名下应读到 value，实际 %q", v)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "muchlongername"); ttl == "-1" || ttl == "-2" {
		t.Fatalf("TTL 应随 RENAME 保留，实际 %s", ttl)
	}
	// 账面 = 逐 key 估算之和（换名后 key 长度变了，差额必须结清）
	tenant.mu.RLock()
	var est int64
	for k, e := range db.entries {
		est += db.estimateEntryMemoryUnsafe(k, e)
	}
	used := tenant.usedBytes
	tenant.mu.RUnlock()
	if est != used {
		t.Fatalf("RENAME 后账面漂移：估算=%d 账面=%d", est, used)
	}

	if r, _ := run(s, tenant, db, "RENAME", "ghost", "x"); !strings.Contains(r, "no such key") {
		t.Fatalf("RENAME 不存在的 key 应报错，实际 %q", r)
	}
	run(s, tenant, db, "SET", "a", "1")
	run(s, tenant, db, "SET", "b", "2")
	if r, _ := run(s, tenant, db, "RENAMENX", "a", "b"); r != "0" {
		t.Fatalf("RENAMENX 目标存在应返回 0，实际 %s", r)
	}
	if r, _ := run(s, tenant, db, "RENAMENX", "a", "c"); r != "1" {
		t.Fatalf("RENAMENX 应成功，实际 %s", r)
	}

	// SCAN 索引在换名后必须自洽
	all, _ := scanAll(t, s, tenant, db)
	for _, k := range all {
		if !db.KeyExists(k) {
			t.Fatalf("SCAN 返回了不存在的 key %s", k)
		}
	}
}

func TestCopyIsDeep(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "RPUSH", "src", "a", "b")
	if r, _ := run(s, tenant, db, "COPY", "src", "dst"); r != "1" {
		t.Fatalf("COPY 应返回 1，实际 %s", r)
	}
	// 深拷贝：改源不能影响目标
	run(s, tenant, db, "RPUSH", "src", "c")
	if n, _ := run(s, tenant, db, "LLEN", "dst"); n != "2" {
		t.Fatalf("COPY 未深拷贝：源修改污染了目标，LLEN(dst)=%s", n)
	}
	if r, _ := run(s, tenant, db, "COPY", "src", "dst"); r != "0" {
		t.Fatalf("目标存在且无 REPLACE 应返回 0，实际 %s", r)
	}
	if r, _ := run(s, tenant, db, "COPY", "src", "dst", "REPLACE"); r != "1" {
		t.Fatalf("REPLACE 应成功，实际 %s", r)
	}
	if n, _ := run(s, tenant, db, "LLEN", "dst"); n != "3" {
		t.Fatalf("REPLACE 后目标应为 3 项，实际 %s", n)
	}
	// hash 深拷贝
	run(s, tenant, db, "HSET", "h1", "f", "v")
	run(s, tenant, db, "COPY", "h1", "h2")
	run(s, tenant, db, "HSET", "h1", "g", "w")
	if n, _ := run(s, tenant, db, "HGETALL", "h2"); n == "" {
		t.Fatal("hash COPY 失败")
	}
	if r, _ := run(s, tenant, db, "HGET", "h2", "g"); r != "" {
		t.Fatalf("hash 未深拷贝，h2 出现了源的新字段：%q", r)
	}
}

func TestFlushDBAccountingAndWatch(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")
	other := newTxSession(t, m, "t")

	sess.send("SET", "k1", "v")
	sess.send("RPUSH", "l1", "a", "b")
	sess.send("EXPIRE", "k1", "100")

	// FLUSHDB 必须让 WATCH 的事务作废（spec 列不出受影响 key，走 touchAll）
	other.send("WATCH", "k1")
	other.send("MULTI")
	other.send("SET", "k1", "fromtx")

	sess.send("FLUSHDB")
	tenant, _ := m.GetTenant("t")
	if used := tenant.GetUsedBytes(); used != 0 {
		t.Fatalf("FLUSHDB 后账面应为 0，实际 %d", used)
	}
	if r := other.send("EXEC"); r.nulls != 1 {
		t.Fatalf("FLUSHDB 后被监视的事务应作废，实际 %v", r.items)
	}
	if got := sess.send("DBSIZE").last(); got != "0" {
		t.Fatalf("FLUSHDB 后 DBSIZE 应为 0，实际 %s", got)
	}
}

func TestStringExtras(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if n, _ := run(s, tenant, db, "APPEND", "a", "Hello"); n != "5" {
		t.Fatalf("APPEND 新键应返回 5，实际 %s", n)
	}
	if n, _ := run(s, tenant, db, "APPEND", "a", " World"); n != "11" {
		t.Fatalf("APPEND 应返回 11，实际 %s", n)
	}
	if v, _ := run(s, tenant, db, "GET", "a"); v != "Hello World" {
		t.Fatalf("APPEND 结果错：%q", v)
	}
	if n, _ := run(s, tenant, db, "STRLEN", "a"); n != "11" {
		t.Fatalf("STRLEN=%s", n)
	}
	if v, _ := run(s, tenant, db, "GETRANGE", "a", "0", "4"); v != "Hello" {
		t.Fatalf("GETRANGE 0 4 = %q", v)
	}
	if v, _ := run(s, tenant, db, "GETRANGE", "a", "-5", "-1"); v != "World" {
		t.Fatalf("GETRANGE -5 -1 = %q", v)
	}
	if n, _ := run(s, tenant, db, "SETRANGE", "a", "6", "Redis"); n != "11" {
		t.Fatalf("SETRANGE 返回 %s", n)
	}
	if v, _ := run(s, tenant, db, "GET", "a"); v != "Hello Redis" {
		t.Fatalf("SETRANGE 结果 %q", v)
	}
	// SETRANGE 越界补零
	run(s, tenant, db, "SETRANGE", "pad", "3", "x")
	if v, _ := run(s, tenant, db, "STRLEN", "pad"); v != "4" {
		t.Fatalf("补零后长度应为 4，实际 %s", v)
	}

	if v, _ := run(s, tenant, db, "GETDEL", "a"); v != "Hello Redis" {
		t.Fatalf("GETDEL 应返回旧值，实际 %q", v)
	}
	if _, isNull := run(s, tenant, db, "GET", "a"); !isNull {
		t.Fatal("GETDEL 后 key 应消失")
	}
	if _, isNull := run(s, tenant, db, "GETDEL", "ghost"); !isNull {
		t.Fatal("GETDEL 不存在的 key 应返回 nil")
	}

	run(s, tenant, db, "SET", "g", "v")
	if v, _ := run(s, tenant, db, "GETEX", "g", "EX", "100"); v != "v" {
		t.Fatalf("GETEX 应返回值，实际 %q", v)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "g"); ttl == "-1" {
		t.Fatal("GETEX EX 后应有 TTL")
	}
	run(s, tenant, db, "GETEX", "g", "PERSIST")
	if ttl, _ := run(s, tenant, db, "TTL", "g"); ttl != "-1" {
		t.Fatalf("GETEX PERSIST 后 TTL 应为 -1，实际 %s", ttl)
	}

	if v, _ := run(s, tenant, db, "INCRBYFLOAT", "f", "10.5"); v != "10.5" {
		t.Fatalf("INCRBYFLOAT=%q", v)
	}
	if v, _ := run(s, tenant, db, "INCRBYFLOAT", "f", "0.1"); v != "10.6" {
		t.Fatalf("INCRBYFLOAT 第二次=%q", v)
	}
	if r, _ := run(s, tenant, db, "INCRBYFLOAT", "a2", "abc"); !strings.Contains(r, "not a valid float") {
		t.Fatalf("非法浮点应报错，实际 %q", r)
	}

	if r, _ := run(s, tenant, db, "MSETNX", "m1", "1", "m2", "2"); r != "1" {
		t.Fatalf("MSETNX 全新应返回 1，实际 %s", r)
	}
	if r, _ := run(s, tenant, db, "MSETNX", "m2", "x", "m3", "3"); r != "0" {
		t.Fatalf("MSETNX 有存在项应返回 0，实际 %s", r)
	}
	if _, isNull := run(s, tenant, db, "GET", "m3"); !isNull {
		t.Fatal("MSETNX 失败时不应写入任何 key")
	}
}

func TestKeyExtraMisc(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if _, isNull := run(s, tenant, db, "RANDOMKEY"); !isNull {
		t.Fatal("空库 RANDOMKEY 应返回 nil")
	}
	run(s, tenant, db, "SET", "only", "v")
	if v, _ := run(s, tenant, db, "RANDOMKEY"); v != "only" {
		t.Fatalf("RANDOMKEY 应返回 only，实际 %q", v)
	}
	if n, _ := run(s, tenant, db, "TOUCH", "only", "ghost"); n != "1" {
		t.Fatalf("TOUCH 应返回 1，实际 %s", n)
	}
	if n, _ := run(s, tenant, db, "UNLINK", "only", "ghost"); n != "1" {
		t.Fatalf("UNLINK 应返回 1，实际 %s", n)
	}
}
