package redis

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestExpireConditions(t *testing.T) {
	for _, cmd := range []string{"EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"} {
		t.Run(cmd, func(t *testing.T) {
			m := newWatchExpiryManager(t)
			sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
			synctest.Test(t, func(t *testing.T) {
				now := time.Now().UnixMilli()
				// 固定同一命令时刻，四种单位/基准必须得到相同的绝对过期时间。
				arg := func(seconds int64) string {
					value := seconds * 1000
					if strings.HasSuffix(cmd, "AT") {
						value += now
					}
					if !strings.HasPrefix(cmd, "P") {
						value /= 1000
					}
					return strconv.FormatInt(value, 10)
				}
				checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
				base := sess.tenant.GetUsedBytes()
				verify := expectNoCounterOrExpiryWrite(t, sess, observer, "k", "missing")
				checkTxFrame(t, sess, ":0\r\n", cmd, "missing", arg(1), "NX")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(1), "XX")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(1), "gT")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(-1), "XX", "LT")
				checkTxFrame(t, sess, ":-1\r\n", "PTTL", "k")
				verify()

				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(10), "lT")
				checkTxFrame(t, sess, ":10000\r\n", "PTTL", "k")
				verify = expectNoCounterOrExpiryWrite(t, sess, observer, "k")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(0), "NX")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(-1), "GT")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(11), "LT")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(10), "XX", "GT")
				checkTxFrame(t, sess, ":0\r\n", cmd, "k", arg(10), "LT", "XX")
				checkTxFrame(t, sess, ":10000\r\n", "PTTL", "k")
				verify()

				log := &recordingAOF{}
				sess.s.SetAOF(log)
				checkTxFrame(t, observer, "+OK\r\n", "WATCH", "k")
				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(11), "Gt", "xX")
				checkTxFrame(t, observer, "+OK\r\n", "MULTI")
				if got := observer.send("EXEC"); got.nulls != 1 {
					t.Fatalf("条件命中后 WATCH 未作废，回复 %v", got.items)
				}
				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(9), "XX", "LT")
				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(1), "XX")
				if sess.tenant.GetUsedBytes() != base+ttlOverheadBytes || sumEstimatedKeys(sess.tenant) != base+ttlOverheadBytes {
					t.Fatal("更新 TTL 重复计费")
				}
				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(0), "LT")
				checkTxFrame(t, sess, ":0\r\n", "EXISTS", "k")
				entries := log.snapshot()
				if len(entries) != 4 || entries[3].command != "DEL" || !slices.Equal(entries[3].args, []string{"k"}) || sess.tenant.GetUsedBytes() != 0 {
					t.Fatalf("立即删除后的日志或计费错误，日志 %v", entries)
				}
				for i, seconds := range []int64{11, 9, 1} {
					want := []string{"k", strconv.FormatInt(now+seconds*1000, 10)}
					if entries[i].command != "PEXPIREAT" || !slices.Equal(entries[i].args, want) {
						t.Fatalf("日志应只记录绝对毫秒时刻 %v，得到 %v", want, entries[i])
					}
				}
				checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
				checkTxFrame(t, sess, ":1\r\n", cmd, "k", arg(1), "nx", "NX")
				checkTxFrame(t, sess, ":1000\r\n", "PTTL", "k")
			})
		})
	}
}

func TestExpireInvalidArguments(t *testing.T) {
	m := newWatchExpiryManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v", "PX", "60000")
	deadline := sess.send("PEXPIRETIME", "k").last()
	verify := expectNoCounterOrExpiryWrite(t, sess, observer, "k")
	for _, cmd := range []string{"EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"} {
		for _, flag := range []string{"XX", "GT", "LT"} {
			checkTxFrame(t, sess, "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n", cmd, "k", "0", flag, "NX")
		}
		checkTxFrame(t, sess, "-ERR GT and LT options at the same time are not compatible\r\n", cmd, "k", "0", "GT", "XX", "LT")
		checkTxFrame(t, sess, "-ERR Unsupported option bad\r\n", cmd, "k", "0", "bad")
		for _, n := range []string{"+1", "01", "-0", "9223372036854775808", "-9223372036854775809"} {
			checkTxFrame(t, sess, "-"+errMsgNotInteger+"\r\n", cmd, "k", n)
		}
		invalidTime := "-ERR invalid expire time in '" + strings.ToLower(cmd) + "' command\r\n"
		checkTxFrame(t, sess, invalidTime, cmd, "k", "9223372036854775807")
		if !strings.HasPrefix(cmd, "P") {
			checkTxFrame(t, sess, invalidTime, cmd, "k", "-9223372036854775808")
		}
	}
	if sess.send("PEXPIRETIME", "k").last() != deadline {
		t.Fatal("非法参数改变了 TTL")
	}
	verify()
}

func TestExpireMillisecondPrecision(t *testing.T) {
	m := newWatchExpiryManager(t)
	sess := newTxSession(t, m, "t")
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(750 * time.Microsecond)
		now := time.Now().UnixMilli()
		ms := func(n int64) string { return strconv.FormatInt(n, 10) }
		checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
		checkTxFrame(t, sess, ":1\r\n", "PEXPIRE", "k", "1500", "NX")
		checkTxFrame(t, sess, ":1500\r\n", "PTTL", "k")
		checkTxFrame(t, sess, ":2\r\n", "TTL", "k")
		checkTxFrame(t, sess, ":0\r\n", "PEXPIREAT", "k", ms(now+1500), "LT")
		checkTxFrame(t, sess, ":1\r\n", "PEXPIREAT", "k", ms(now+1499), "LT")
		checkTxFrame(t, sess, ":1\r\n", "TTL", "k")
		checkTxFrame(t, sess, ":1\r\n", "PEXPIRE", "k", "1500", "GT")
		const maxMs = math.MaxInt64 / int64(time.Millisecond)
		checkTxFrame(t, sess, ":1\r\n", "PEXPIRE", "k", ms(maxMs-now), "GT")
		checkTxFrame(t, sess, "-ERR invalid expire time in 'pexpire' command\r\n", "PEXPIRE", "k", ms(maxMs-now+1))
		checkTxFrame(t, sess, "-ERR invalid expire time in 'pexpireat' command\r\n", "PEXPIREAT", "k", ms(maxMs+1))
		checkTxFrame(t, sess, ":"+ms(maxMs)+"\r\n", "PEXPIRETIME", "k")
		checkTxFrame(t, sess, ":1\r\n", "PEXPIRE", "k", "1", "LT")
		checkTxFrame(t, sess, ":1\r\n", "PTTL", "k")
		time.Sleep(250 * time.Microsecond)
		for _, cmd := range []string{"TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME"} {
			checkTxFrame(t, sess, ":-2\r\n", cmd, "k")
		}
		checkTxFrame(t, sess, ":0\r\n", "EXPIRE", "k", "10", "NX")
		checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
		checkTxFrame(t, sess, ":1\r\n", "PEXPIREAT", "k", ms(math.MinInt64), "LT")
		checkTxFrame(t, sess, ":0\r\n", "EXISTS", "k")
	})
}

func TestExpireQuotaAndJournal(t *testing.T) {
	m := newWatchExpiryManager(t)
	sess, observer := newTxSession(t, m, "t"), newTxSession(t, m, "t")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
	base := sess.tenant.GetUsedBytes()
	sess.tenant.SetEvictionPolicy(EvictAllKeysLRU)
	sess.tenant.SetMemoryLimit(base + ttlOverheadBytes - 1)
	verify := expectNoCounterOrExpiryWrite(t, sess, observer, "k")
	checkTxFrame(t, sess, "-"+errMsgMemoryLimit+"\r\n", "EXPIRE", "k", "60", "NX")
	checkTxFrame(t, sess, ":-1\r\n", "PTTL", "k")
	verify()

	log := &recordingAOF{}
	sess.s.SetAOF(log)
	sess.tenant.SetMemoryLimit(2 * base)
	checkTxFrame(t, sess, "+OK\r\n", "SET", "k", "v")
	checkTxFrame(t, sess, "+OK\r\n", "SET", "x", "v")
	checkTxFrame(t, sess, ":0\r\n", "EXPIRE", "k", "60", "XX")
	checkTxFrame(t, sess, ":2\r\n", "EXISTS", "k", "x")
	checkTxFrame(t, sess, "+OK\r\n", "MULTI")
	checkTxFrame(t, sess, "+QUEUED\r\n", "EXPIRE", "k", "60", "NX")
	checkTxFrame(t, sess, "+QUEUED\r\n", "PEXPIRE", "k", "1", "XX", "GT")
	checkTxFrame(t, sess, "*2\r\n:1\r\n:0\r\n", "EXEC")
	deadline := sess.send("PEXPIRETIME", "k").last()
	entries := log.snapshot()
	effects := journalEffects(t, entries)
	if len(entries) != 3 || len(effects) != 4 || effects[2].command != "DEL" || !slices.Equal(effects[2].args, []string{"x"}) ||
		effects[3].command != "PEXPIREAT" || !slices.Equal(effects[3].args, []string{"k", deadline}) {
		t.Fatalf("事务未按实际效果记录淘汰和过期操作，得到 %v", effects)
	}
	replayed := newWatchExpiryManager(t)
	for _, entry := range entries {
		if err := ReplayCommand(replayed, entry.instanceID, entry.db, entry.command, entry.args); err != nil {
			t.Fatal(err)
		}
	}
	for _, client := range []*txSession{sess, newTxSession(t, replayed, "t")} {
		checkTxFrame(t, client, ":0\r\n", "EXISTS", "x")
		checkTxFrame(t, client, ":"+deadline+"\r\n", "PEXPIRETIME", "k")
		if client.tenant.GetUsedBytes() != base+ttlOverheadBytes || sumEstimatedKeys(client.tenant) != base+ttlOverheadBytes {
			t.Fatal("淘汰和设置 TTL 后计费偏差")
		}
	}
}
