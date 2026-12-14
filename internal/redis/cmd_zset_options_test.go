package redis

import (
	"slices"
	"strings"
	"testing"
)

func requireZReply(t *testing.T, sess *txSession, cmd []string, want ...string) {
	t.Helper()
	if got := sess.send(cmd...).items; !slices.Equal(got, want) {
		t.Fatalf("%q 返回 %q，期望 %q", cmd, got, want)
	}
}

func TestZAddOptionsInOrder(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	for _, tc := range []struct{ cmd, want string }{
		{"ZADD z XX 4 a", "0"},
		{"ZADD z XX INCR 1 a", "(nil)"},
		{"EXISTS z", "0"},
		{"ZADD z nx CH 2 a 9 a 3 b", "2"},
		{"ZSCORE z a", "2"},
		{"ZADD z XX gT ch 5 a 4 a 6 a 7 c", "2"},
		{"ZSCORE z a", "6"},
		{"ZSCORE z c", "(nil)"},
		{"ZADD z LT CH 4 a 5 a 4 a 8 c 3 c", "3"},
		{"ZADD z GT -5 d", "1"},
		{"ZADD z CH 1 a 1 a 4 a", "2"},
		{"ZADD z XX 10 a 5 e", "0"},
		{"ZADD z XX GT INCR CH -3 a", "(nil)"},
		{"ZADD z NX INCR 1 a", "(nil)"},
		{"ZADD z INCR XX LT -3 a", "7"},
		{"ZADD z INCR XX LT 0 a", "(nil)"},
		{"ZADD z ch INCR 0 a", "7"},
		{"ZADD z incr Nx 0.25 e", "0.25"},
		{"ZADD z INCR gt 0.75 e", "1"},
		{"ZADD z NX -Inf min +INF max", "2"},
		{"ZADD z NX INCR -inf max", "(nil)"},
		{"ZADD z INCR 1 max", "inf"},
		{"ZINCRBY z -1 min", "-inf"},
		{"ZADD z 1e308 f", "1"},
		{"ZADD z INCR 1e308 f", "inf"},
	} {
		requireZReply(t, sess, strings.Fields(tc.cmd), tc.want)
	}
	requireZReply(t, sess, []string{"ZRANGE", "z", "0", "-1", "WITHSCORES"},
		"*16", "min", "-inf", "d", "-5", "e", "1", "b", "3", "c", "3", "a", "7", "f", "inf", "max", "inf")
	if used := sess.tenant.GetUsedBytes(); used != sumEstimatedKeys(sess.tenant) {
		t.Fatalf("重复成员造成内存账目偏差，计费 %d", used)
	}
}

func TestZAddOptionsAtomicity(t *testing.T) {
	m := newTxManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	ts := sess.tenant
	ts.SetEvictionPolicy(EvictAllKeysLRU)
	requireZReply(t, sess, []string{"ZADD", "z", "1", "a", "inf", "b"}, "2")
	requireZReply(t, sess, []string{"EXPIRE", "z", "3600"}, "1")
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	requireZReply(t, observer, []string{"WATCH", "z"}, "OK")
	for _, tc := range []struct{ cmd, msg string }{
		{"ZADD z NX XX 1 a", "XX and NX"},
		{"ZADD z GT LT 1 a", "GT, LT"},
		{"ZADD z LT NX 2 c", "GT, LT"},
		{"ZADD z NX GT 1 a", "GT, LT"},
		{"ZADD z INCR 2 a 3 b", "single increment-element pair"},
		{"ZADD z CH INCR", errMsgSyntax},
		{"ZADD z GT 2 a 3", errMsgSyntax},
		{"ZADD z GT 2 a NaN b", errMsgNotFloat},
		{"ZADD z NX NaN a", errMsgNotFloat},
		{"ZADD z CH 2 a 1e500 a", errMsgNotFloat},
		{"ZADD z CH 2 a 1_0 a", errMsgNotFloat},
		{"ZADD z XX INCR -inf b", "resulting score is not a number"},
		{"ZINCRBY z -inf b", "resulting score is not a number"},
		{"ZADD z GT CH 3 a 4 c 5 c", errMsgMemoryLimit},
		{"ZADD z INCR NX 2 c", errMsgMemoryLimit},
	} {
		r := sess.send(strings.Fields(tc.cmd)...)
		if len(r.errs) != 1 || !strings.Contains(r.errs[0], tc.msg) {
			t.Fatalf("%s 收到 %q，期望错误包含 %q", tc.cmd, r.items, tc.msg)
		}
	}
	for _, tc := range []struct{ cmd, want string }{
		{"ZADD z CH NX 2 a", "0"},
		{"ZADD z XX 2 c", "0"},
		{"ZADD z GT INCR -1 a", "(nil)"},
		{"ZADD z XX INCR 0 a", "1"},
		{"ZADD z 1 a", "0"},
		{"ZINCRBY z 0 a", "1"},
	} {
		requireZReply(t, sess, strings.Fields(tc.cmd), tc.want)
	}
	requireZReply(t, observer, []string{"MULTI"}, "OK")
	requireZReply(t, observer, []string{"ZRANGE", "z", "0", "-1", "WITHSCORES"}, "QUEUED")
	requireZReply(t, observer, []string{"EXEC"}, "*1", "*4", "a", "1", "b", "inf")
	if ts.EvictedKeys() != 0 || len(log.snapshot()) != 0 || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before {
		t.Fatal("拒绝写入或没有变更时出现了淘汰、日志或计费变更")
	}
	requireZReply(t, observer, []string{"WATCH", "z"}, "OK")
	requireZReply(t, sess, []string{"ZADD", "z", "XX", "GT", "2", "a"}, "0")
	requireZReply(t, observer, []string{"MULTI"}, "OK")
	requireZReply(t, observer, []string{"EXEC"}, "(nil)")
	if got := sess.send("TTL", "z").last(); strings.HasPrefix(got, "-") || ts.GetUsedBytes() != before {
		t.Fatalf("修改分值后原 TTL 或账目异常，TTL 为 %q", got)
	}
}

func TestZRangeOptionsAndAliases(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	requireZReply(t, sess, strings.Fields("ZADD z -inf min 1 a 2 b 2 c 3 d inf max"), "6")
	requireZReply(t, sess, strings.Fields("ZADD l 5 a 5 b 5 c 5 d"), "4")
	for _, tc := range []struct{ cmd, want string }{
		{"ZRANGE z -3 -1 rev", "*3 b a min"},
		{"ZREVRANGE z -3 -1 WITHSCORES", "*6 b 2 a 1 min -inf"},
		{"ZRANGE z (-inf (+inf BYSCORE", "*4 a b c d"},
		{"ZRANGE z (+inf (-inf REV BYSCORE", "*4 d c b a"},
		{"ZRANGE z +inf -inf LIMIT 1 2 REV byscore withscores", "*4 d 3 c 2"},
		{"ZRANGE z (1 3 WITHSCORES BYSCORE LIMIT 1 -2", "*4 c 2 d 3"},
		{"ZRANGEBYSCORE z (1 3 WITHSCORES LIMIT 1 -2", "*4 c 2 d 3"},
		{"ZREVRANGEBYSCORE z +inf -inf LIMIT 1 2 WITHSCORES", "*4 d 3 c 2"},
		{"ZRANGE z -inf +inf BYSCORE LIMIT 0 0", "*0"},
		{"ZRANGEBYSCORE z -inf +inf LIMIT -1 2", "*0"},
		{"ZRANGE z -inf +inf BYSCORE LIMIT 9223372036854775807 2", "*0"},
		{"ZRANGE z -inf +inf BYSCORE REV", "*0"},
		{"ZRANGE l [b (d BYLEX", "*2 b c"},
		{"ZRANGE l (d [a BYLEX REV LIMIT 1 -1", "*2 b a"},
		{"ZREVRANGEBYLEX l (d [a LIMIT 1 -1", "*2 b a"},
		{"ZRANGEBYLEX l (a + LIMIT 1 1", "*1 c"},
		{"ZRANGE l + - REV BYLEX LIMIT 0 0", "*0"},
		{"ZRANGE l - + BYLEX LIMIT -1 1", "*0"},
		{"ZRANGE empty - + BYLEX", "*0"},
		{"ZRANK z c withscore", "*2 3 2"},
		{"ZREVRANK z c WITHSCORE", "*2 2 2"},
		{"ZRANK z missing WITHSCORE", "(nil)"},
		{"ZREVRANK missing c WITHSCORE", "(nil)"},
	} {
		requireZReply(t, sess, strings.Fields(tc.cmd), strings.Fields(tc.want)...)
	}
	requireZReply(t, sess, []string{"ZADD", "binary", "0", "", "0", "a\x00", "0", "a\xff", "0", "\xff"}, "4")
	requireZReply(t, sess, []string{"ZRANGE", "binary", "[a\xff", "[", "BYLEX", "REV"}, "*3", "a\xff", "a\x00", "")
}

func TestZRangeOptionsRejectBeforeStore(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	requireZReply(t, sess, []string{"SET", "dst", "keep"}, "OK")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	for _, tc := range []struct{ args, msg string }{
		{"0 -1 BYSCORE BYLEX", errMsgSyntax},
		{"0 -1 BYSCORE BYSCORE", errMsgSyntax},
		{"0 -1 REV REV", errMsgSyntax},
		{"0 -1 LIMIT 0 -1", "LIMIT is only supported"},
		{"0 -1 BYSCORE LIMIT 2", errMsgSyntax},
		{"0 -1 BYSCORE LIMIT a 1", errMsgNotInteger},
		{"0 -1 BYSCORE LIMIT 0 01", errMsgNotInteger},
		{"+1 2", errMsgNotInteger},
		{"0 9223372036854775808", errMsgNotInteger},
		{"-inf (NaN BYSCORE", "min or max is not a float"},
		{"- bad BYLEX", "min or max not valid string range item"},
	} {
		for _, prefix := range []string{"ZRANGE missing ", "ZRANGESTORE dst missing "} {
			r := sess.send(strings.Fields(prefix + tc.args)...)
			if len(r.errs) != 1 || !strings.Contains(r.errs[0], tc.msg) {
				t.Fatalf("%s%s 收到 %q，期望错误包含 %q", prefix, tc.args, r.items, tc.msg)
			}
		}
	}
	for _, cmd := range []string{
		"ZRANGE missing - + BYLEX WITHSCORES", "ZREVRANGE missing 0 2 REV",
		"ZRANGEBYSCORE missing 1 2 REV", "ZREVRANGEBYLEX missing + - BYLEX",
		"ZRANK missing a WITHSCORES", "ZREVRANK missing a unknown", "ZRANGESTORE dst missing 0 -1 WITHSCORES",
	} {
		if got := sess.send(strings.Fields(cmd)...).last(); !strings.HasPrefix(got, "!"+errMsgSyntax) {
			t.Fatalf("%s 期望语法错误，收到 %q", cmd, got)
		}
	}
	for _, cmd := range []string{"ZRANGE dst 0 1 BYSCORE", "ZRANK dst a WITHSCORE", "ZRANGESTORE dst dst 0 -1", "ZADD dst XX INCR 1 a"} {
		requireZReply(t, sess, strings.Fields(cmd), "!"+ErrMsgWrongType)
	}
	requireZReply(t, sess, []string{"GET", "dst"}, "keep")
	if len(log.snapshot()) != 0 {
		t.Fatal("解析或类型错误写入了 AOF")
	}
}

func TestZRangeStoreQuotaAndWatch(t *testing.T) {
	base := t.TempDir()
	m := newTxManager(t)
	writer := newTxSession(t, m, "t")
	srcWatcher, dstWatcher := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	ts := writer.tenant
	ts.diskKVBase = base
	if err := ts.SetStorageMode(StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	ts.SetEvictionPolicy(EvictAllKeysLRU)
	requireZReply(t, writer, strings.Fields("ZADD src 1 a 1 b 1 c 1 d"), "4")
	requireZReply(t, writer, strings.Fields("SET dst keep EX 3600"), "OK")
	requireZReply(t, srcWatcher, []string{"WATCH", "src"}, "OK")
	requireZReply(t, dstWatcher, []string{"WATCH", "dst"}, "OK")
	log := &recordingAOF{}
	writer.s.SetAOF(log)
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	requireZReply(t, writer, strings.Fields("ZRANGESTORE dst src 0 -1"), "!"+errMsgMemoryLimit)
	requireZReply(t, writer, []string{"GET", "dst"}, "keep")
	requireZReply(t, writer, []string{"ZCARD", "src"}, "4")
	if ts.EvictedKeys() != 0 || ts.GetUsedBytes() != before || len(log.snapshot()) != 0 || txStateFor(dstWatcher.conn).dirty.Load() {
		t.Fatal("配额不足时源或目标被淘汰，或产生了计费、日志、WATCH 变更")
	}
	ts.SetMemoryLimit(before + zsetMemberSize("b") + zsetMemberSize("c"))
	requireZReply(t, writer, strings.Fields("ZRANGESTORE dst src + [a REV LIMIT 1 2 BYLEX"), "2")
	requireZReply(t, writer, strings.Fields("ZRANGE dst 0 -1 WITHSCORES"), "*4", "b", "1", "c", "1")
	requireZReply(t, writer, []string{"TTL", "dst"}, "-1")
	requireZReply(t, srcWatcher, []string{"MULTI"}, "OK")
	requireZReply(t, srcWatcher, []string{"EXEC"}, "*0")
	requireZReply(t, dstWatcher, []string{"MULTI"}, "OK")
	requireZReply(t, dstWatcher, []string{"EXEC"}, "(nil)")
	requireZReply(t, writer, strings.Fields("ZRANGESTORE dst dst 0 0 REV"), "1")
	requireZReply(t, writer, strings.Fields("ZRANGE dst 0 -1"), "*1", "c")
	requireZReply(t, writer, strings.Fields("ZRANGESTORE dst src 1 1 BYSCORE LIMIT 0 0"), "0")
	requireZReply(t, dstWatcher, []string{"WATCH", "dst"}, "OK")
	requireZReply(t, writer, strings.Fields("ZRANGESTORE dst missing 0 -1"), "0")
	requireZReply(t, dstWatcher, []string{"MULTI"}, "OK")
	requireZReply(t, dstWatcher, []string{"EXEC"}, "*0")
	entries := log.snapshot()
	if len(entries) != 3 || entries[2].command != "DEL" || !slices.Equal(entries[2].args, []string{"dst"}) {
		t.Fatalf("空范围仅应传播实际删除，收到 %+v", entries)
	}
	if ts.GetKeyCount() != 1 || ts.GetUsedBytes() != sumEstimatedKeys(ts) {
		t.Fatal("原地替换或空范围删除后账目有误")
	}
}

func TestZSetOptionsTransactionReplay(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	requireZReply(t, sess, strings.Fields("ZADD z CH 1 b 3 a 2 b -inf min"), "4")
	requireZReply(t, sess, []string{"MULTI"}, "OK")
	for _, raw := range []string{
		"ZADD z GT XX INCR 1.5 b", "ZADD z NX INCR 2 a", "ZADD z XX 1 x",
		"ZADD z NX GT 3 a", "ZRANK z b WITHSCORE", "ZREVRANK z b WITHSCORE",
		"ZRANGESTORE out z +inf (0 BYSCORE REV LIMIT 0 1", "ZRANGE out 0 -1 WITHSCORES",
	} {
		requireZReply(t, sess, strings.Fields(raw), "QUEUED")
	}
	requireZReply(t, sess, []string{"EXEC"}, "*8", "3.5", "(nil)", "0",
		"!ERR GT, LT, and/or NX options at the same time are not compatible",
		"*2", "2", "3.5", "*2", "0", "3.5", "1", "*2", "b", "3.5")
	requireZReply(t, sess, []string{"EVAL", "return redis.call('ZADD', KEYS[1], 'INCR', 'LT', -1, 'a')", "1", "z"}, "2")
	requireZReply(t, sess, []string{"ZINCRBY", "z", "0.5", "a"}, "2.5")
	entries := log.snapshot()
	if len(entries) != 4 || entries[0].command != "ZADD" || !slices.Equal(entries[0].args, strings.Fields("z 2 b 3 a -inf min")) ||
		entries[1].command != batchCommand || entries[2].command != "ZADD" || !slices.Equal(entries[2].args, strings.Fields("z 2 a")) ||
		entries[3].command != "ZADD" || !slices.Equal(entries[3].args, strings.Fields("z 2.5 a")) {
		t.Fatalf("应只按首次生效顺序记录最终分值，实际 %+v", entries)
	}
	batch, err := decodeWriteBatch(entries[1].args)
	if err != nil || len(batch) != 2 || batch[0].cmd != "ZADD" || !slices.Equal(batch[0].args, strings.Fields("z 3.5 b")) || batch[1].cmd != "ZRANGESTORE" {
		t.Fatalf("事务只应传播两条已生效的写入，收到 %+v，错误 %v", batch, err)
	}
	m := newTxManager(t)
	for _, entry := range entries {
		if err := ReplayCommand(m, entry.instanceID, entry.db, entry.command, entry.args); err != nil {
			t.Fatalf("回放 %s 失败，%v", entry.command, err)
		}
	}
	probe := newTxSession(t, m, "t")
	requireZReply(t, probe, strings.Fields("ZRANGE z 0 -1 WITHSCORES"), "*6", "min", "-inf", "a", "2.5", "b", "3.5")
	requireZReply(t, probe, strings.Fields("ZRANGE out 0 -1 WITHSCORES"), "*2", "b", "3.5")
}

func TestZSetOptionsProtocol(t *testing.T) {
	for _, proto := range []int{2, 3} {
		sess := newTxSession(t, newTxManager(t), "t")
		sess.s.SetAOF(&recordingAOF{})
		getConnCtx(sess.conn).proto = proto
		conn := &bufferConn{base: sess.conn}
		for _, tc := range []struct{ cmd, resp2, resp3 string }{
			{"ZADD z NX INCR 1.5 a", "$3\r\n1.5\r\n", ",1.5\r\n"},
			{"ZADD z NX INCR 1.5 a", "$-1\r\n", "_\r\n"},
			{"ZRANGE z -inf +inf BYSCORE WITHSCORES", "*2\r\n$1\r\na\r\n$3\r\n1.5\r\n", "*1\r\n*2\r\n$1\r\na\r\n,1.5\r\n"},
			{"ZRANK z a WITHSCORE", "*2\r\n:0\r\n$3\r\n1.5\r\n", "*2\r\n:0\r\n,1.5\r\n"},
			{"ZREVRANK z missing WITHSCORE", "$-1\r\n", "_\r\n"},
			{"MULTI", "+OK\r\n", "+OK\r\n"},
			{"ZADD z XX INCR +inf a", "+QUEUED\r\n", "+QUEUED\r\n"},
			{"ZREVRANK z a WITHSCORE", "+QUEUED\r\n", "+QUEUED\r\n"},
			{"EXEC", "*2\r\n$3\r\ninf\r\n*2\r\n:0\r\n$3\r\ninf\r\n", "*2\r\n,inf\r\n*2\r\n:0\r\n,inf\r\n"},
		} {
			sess.s.dispatch(conn, makeCommand(strings.Fields(tc.cmd)...))
			want := tc.resp2
			if proto == 3 {
				want = tc.resp3
			}
			if got := string(conn.take()); got != want {
				t.Fatalf("RESP%d %s 返回 %q，期望 %q", proto, tc.cmd, got, want)
			}
		}
	}
}
