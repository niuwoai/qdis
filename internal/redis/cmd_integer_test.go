package redis

import "testing"

// 从真实分发入口检查拒绝写入和条件未命中，覆盖 WATCH、AOF 和增量计费。
func expectNoCounterOrExpiryWrite(t *testing.T, sess, observer *txSession, keys ...string) func() {
	t.Helper()
	before := sess.tenant.GetUsedBytes()
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	checkTxFrame(t, observer, "+OK\r\n", append([]string{"WATCH"}, keys...)...)
	return func() {
		t.Helper()
		if sess.tenant.GetUsedBytes() != before || sumEstimatedKeys(sess.tenant) != before || len(log.snapshot()) != 0 {
			t.Fatal("未写入时计费或日志改变")
		}
		checkTxFrame(t, observer, "+OK\r\n", "MULTI")
		checkTxFrame(t, observer, "*0\r\n", "EXEC")
	}
}

func TestCounterStrictIntegers(t *testing.T) {
	for _, raw := range []string{"", "+1", "00", "001", "-0", "-01", " 1", "1 ", "1.0", "1\x00", "9223372036854775808", "-9223372036854775809"} {
		t.Run(raw, func(t *testing.T) {
			m := newWatchExpiryManager(t)
			sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			checkTxFrame(t, sess, "+OK\r\n", "SET", "s", raw, "PX", "60000")
			checkTxFrame(t, sess, ":1\r\n", "HSET", "h", "f", raw)
			checkTxFrame(t, sess, ":1\r\n", "EXPIRE", "h", "60")
			sTTL, hTTL := sess.send("PEXPIRETIME", "s").last(), sess.send("PEXPIRETIME", "h").last()
			verify := expectNoCounterOrExpiryWrite(t, sess, observer, "s", "h", "missing")
			for _, cmd := range [][]string{
				{"INCR", "s"}, {"DECR", "s"}, {"INCRBY", "s", "1"}, {"DECRBY", "s", "1"},
				{"INCRBY", "missing", raw}, {"DECRBY", "missing", raw}, {"HINCRBY", "missing", "f", raw},
			} {
				checkTxFrame(t, sess, "-"+errMsgNotInteger+"\r\n", cmd...)
			}
			checkTxFrame(t, sess, "-ERR hash value is not an integer\r\n", "HINCRBY", "h", "f", "1")
			checkTxFrame(t, sess, ":0\r\n", "EXISTS", "missing")
			if sess.send("GET", "s").last() != raw || sess.send("HGET", "h", "f").last() != raw ||
				sess.send("PEXPIRETIME", "s").last() != sTTL || sess.send("PEXPIRETIME", "h").last() != hTTL {
				t.Fatal("拒绝非法整数后值或 TTL 改变")
			}
			verify()
		})
	}
}

func TestCounterOverflowAndBoundaries(t *testing.T) {
	const (
		minInt = "-9223372036854775808"
		maxInt = "9223372036854775807"
	)
	m := newWatchExpiryManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	checkTxFrame(t, sess, ":"+minInt+"\r\n", "INCRBY", "min", minInt)
	checkTxFrame(t, sess, ":"+maxInt+"\r\n", "DECRBY", "max", "-"+maxInt)
	checkTxFrame(t, sess, ":0\r\n", "HINCRBY", "h", "min", "0")
	checkTxFrame(t, sess, ":"+minInt+"\r\n", "HINCRBY", "h", "min", minInt)
	checkTxFrame(t, sess, ":"+maxInt+"\r\n", "HINCRBY", "h", "max", maxInt)
	verify := expectNoCounterOrExpiryWrite(t, sess, observer, "min", "max", "h", "missing")
	for _, cmd := range [][]string{
		{"INCR", "max"}, {"DECR", "min"}, {"INCRBY", "min", "-1"}, {"DECRBY", "max", "-1"},
		{"HINCRBY", "h", "max", "1"}, {"HINCRBY", "h", "min", "-1"},
	} {
		checkTxFrame(t, sess, "-ERR increment or decrement would overflow\r\n", cmd...)
	}
	checkTxFrame(t, sess, "-ERR decrement would overflow\r\n", "DECRBY", "missing", minInt)
	checkTxFrame(t, sess, ":0\r\n", "EXISTS", "missing")
	for key, want := range map[string]string{"min": minInt, "max": maxInt} {
		if sess.send("GET", key).last() != want || sess.send("HGET", "h", key).last() != want {
			t.Fatalf("溢出后边界值 %s 被覆盖", key)
		}
	}
	verify()
}

func TestCounterLegacyReplay(t *testing.T) {
	m := newWatchExpiryManager(t)
	sess := newTxSession(t, m, "t")
	for _, cmd := range [][]string{
		{"SET", "s", "001"}, {"INCRBY", "s", "+1"},
		{"HSET", "h", "f", "-0"}, {"HINCRBY", "h", "f", "03"},
		{"PEXPIREAT", "s", "+4000000000000"},
	} {
		if err := ReplayCommand(m, "t", 0, cmd[0], cmd[1:]); err != nil {
			t.Fatalf("旧日志中的 %s 回放失败，错误 %v", cmd[0], err)
		}
	}
	checkTxFrame(t, sess, "$1\r\n2\r\n", "GET", "s")
	checkTxFrame(t, sess, "$1\r\n3\r\n", "HGET", "h", "f")
	checkTxFrame(t, sess, ":4000000000000\r\n", "PEXPIRETIME", "s")
	checkTxFrame(t, sess, "+OK\r\n", "MULTI")
	checkTxFrame(t, sess, "+QUEUED\r\n", "INCRBY", "s", "+1")
	checkTxFrame(t, sess, "*1\r\n-"+errMsgNotInteger+"\r\n", "EXEC")
	checkTxFrame(t, sess, "$1\r\n2\r\n", "GET", "s")
}

func TestCounterHIncrByOOM(t *testing.T) {
	m := newWatchExpiryManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	charge := keyBaseSize("h") + hashFieldSize("f", "-1")
	sess.tenant.SetMemoryLimit(charge - 1)
	verify := expectNoCounterOrExpiryWrite(t, sess, observer, "h")
	checkTxFrame(t, sess, "-"+errMsgMemoryLimit+"\r\n", "HINCRBY", "h", "f", "-1")
	checkTxFrame(t, sess, ":0\r\n", "EXISTS", "h")
	verify()
	sess.tenant.SetMemoryLimit(charge)
	checkTxFrame(t, sess, ":-1\r\n", "HINCRBY", "h", "f", "-1")
	if sess.tenant.GetUsedBytes() != charge || sumEstimatedKeys(sess.tenant) != charge {
		t.Fatal("刚好达限的 HINCRBY 未正确计费")
	}
}
