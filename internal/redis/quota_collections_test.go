package redis

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

// 用完整分发入口验证拒绝写入时的协议、账目、过期时间和 WATCH 状态。
func TestQuotaProtectsCollectionBeingUpdated(t *testing.T) {
	cases := []struct {
		seed, write, read []string
		want              string
	}{
		{[]string{"SADD", "k", "a"}, []string{"SADD", "k", "b"}, []string{"SMEMBERS", "k"}, "a"},
		{[]string{"HSET", "k", "f", "9"}, []string{"HSET", "k", "f", "10"}, []string{"HGET", "k", "f"}, "9"},
		{[]string{"HSET", "k", "f", "9"}, []string{"HINCRBY", "k", "f", "1"}, []string{"HGET", "k", "f"}, "9"},
		{[]string{"ZADD", "k", "1", "a"}, []string{"ZADD", "k", "2", "b"}, []string{"ZCARD", "k"}, "1"},
		{[]string{"ZADD", "k", "1", "a"}, []string{"ZINCRBY", "k", "1", "b"}, []string{"ZCARD", "k"}, "1"},
		{[]string{"LPUSH", "k", "a"}, []string{"LPUSH", "k", "b"}, []string{"LLEN", "k"}, "1"},
		{[]string{"RPUSH", "k", "a"}, []string{"RPUSH", "k", "b"}, []string{"LLEN", "k"}, "1"},
		{[]string{"RPUSH", "k", "a"}, []string{"LSET", "k", "0", "ab"}, []string{"LINDEX", "k", "0"}, "a"},
		{[]string{"RPUSH", "k", "a"}, []string{"LINSERT", "k", "AFTER", "a", "b"}, []string{"LLEN", "k"}, "1"},
		{[]string{"RPUSH", "k", "a", "b"}, []string{"LMOVE", "k", "dst", "LEFT", "RIGHT"}, []string{"LLEN", "k"}, "2"},
		{[]string{"RPUSH", "k", "a", "b"}, []string{"RPOPLPUSH", "k", "dst"}, []string{"LLEN", "k"}, "2"},
	}
	for _, tc := range cases {
		t.Run(tc.write[0], func(t *testing.T) {
			m := newTxManager(t)
			sess := newTxSession(t, m, "t")
			ts := sess.tenant
			ts.SetEvictionPolicy(EvictAllKeysLRU)
			if r := sess.send(tc.seed...); len(r.errs) != 0 {
				t.Fatal(r.errs)
			}
			if got := sess.send("EXPIRE", "k", "3600").last(); got != "1" {
				t.Fatalf("设置 TTL 失败，收到 %q", got)
			}
			db := ts.GetDB(0)
			ts.mu.RLock()
			expiry := db.ttlKeys["k"]
			ts.mu.RUnlock()
			before := ts.GetUsedBytes()
			ts.SetMemoryLimit(before)
			watch := new(txState)
			ts.watch.watch(watch, 0, []string{"k", "dst"})
			aof := &recordingAOF{}
			sess.s.SetAOF(aof)
			if got := sess.send(tc.write...).last(); got != "!"+errMsgMemoryLimit {
				t.Fatalf("应拒绝写入，收到 %q", got)
			}
			if got := sess.send(tc.read...).last(); got != tc.want {
				t.Fatalf("原值被改动，得到 %q，期望 %q", got, tc.want)
			}
			if ts.GetKeyCount() != 1 || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before {
				t.Fatalf("拒绝后账目有误，键数 %d，用量 %d，原用量 %d", ts.GetKeyCount(), ts.GetUsedBytes(), before)
			}
			if ts.EvictedKeys() != 0 || watch.dirty.Load() || len(aof.snapshot()) != 0 {
				t.Fatal("拒绝写入后产生了淘汰、WATCH 或 AOF 副作用")
			}
			ts.mu.RLock()
			defer ts.mu.RUnlock()
			if expiry == 0 || db.ttlKeys["k"] != expiry {
				t.Fatal("拒绝写入后原 TTL 改变")
			}
		})
	}
}

func TestQuotaSAddOriginalLimit(t *testing.T) {
	s, ts, db := evictionServer(t, 200, EvictAllKeysLRU)
	if r := zrun(s, ts, db, "SADD", "k", "a"); r.err != "" || ts.GetUsedBytes() != 154 {
		t.Fatalf("构造 154 字节集合失败，用量 %d，报错 %q", ts.GetUsedBytes(), r.err)
	}
	if r := zrun(s, ts, db, "SADD", "k", "b"); r.err != errMsgMemoryLimit || !db.KeyExists("k") || ts.GetUsedBytes() != 154 || sumEstimatedKeys(ts) != 154 {
		t.Fatalf("集合写入超限后丢失或账目漂移，用量 %d，报错 %q", ts.GetUsedBytes(), r.err)
	}
}

func TestQuotaIncrementNewKeyChargesBaseBeforeCreation(t *testing.T) {
	for _, tc := range []struct {
		cmd   []string
		value int64
	}{
		{[]string{"HINCRBY", "k", "f", "1"}, hashFieldSize("f", "1")},
		{[]string{"ZINCRBY", "k", "1", "m"}, zsetMemberSize("m")},
	} {
		t.Run(tc.cmd[0], func(t *testing.T) {
			charge := keyBaseSize("k") + tc.value
			s, ts, db := evictionServer(t, charge-1, EvictNone)
			if r := zrun(s, ts, db, tc.cmd[0], tc.cmd[1:]...); r.err != errMsgMemoryLimit || db.KeyExists("k") || ts.GetUsedBytes() != 0 {
				t.Fatalf("首次写入未正确拒绝或留下空键，用量 %d，报错 %q", ts.GetUsedBytes(), r.err)
			}
			ts.SetMemoryLimit(charge)
			if r := zrun(s, ts, db, tc.cmd[0], tc.cmd[1:]...); r.err != "" || ts.GetUsedBytes() != charge || sumEstimatedKeys(ts) != charge {
				t.Fatalf("正好达到配额，写入失败或计费错误，用量 %d，报错 %q", ts.GetUsedBytes(), r.err)
			}
		})
	}
}

func TestQuotaLoweredLimitUsesNetSize(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	ts := sess.tenant
	sess.send("HSET", "h", "f", "123")
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before - 2)
	if got := sess.send("HSET", "h", "f", "12").last(); got != "!"+errMsgMemoryLimit || ts.GetUsedBytes() != before {
		t.Fatalf("下调配额后仍超限的替换应被拒绝，收到 %q", got)
	}
	if got := sess.send("HSET", "h", "f", "1").last(); got != "0" || ts.GetUsedBytes() != before-2 || sumEstimatedKeys(ts) != before-2 {
		t.Fatalf("替换后正好达限应允许写入，收到 %q", got)
	}
}

func TestQuotaHIncrByRejectsOverflow(t *testing.T) {
	for _, tc := range []struct {
		base int64
		step string
	}{
		{math.MaxInt64, "1"}, {math.MinInt64, "-1"},
		{1, strconv.FormatInt(math.MaxInt64, 10)}, {-1, strconv.FormatInt(math.MinInt64, 10)},
	} {
		base := strconv.FormatInt(tc.base, 10)
		t.Run(base, func(t *testing.T) {
			sess := newTxSession(t, newTxManager(t), "t")
			if got := sess.send("HINCRBY", "k", "f", base).last(); got != base {
				t.Fatalf("边界值写入结果 %q，期望 %q", got, base)
			}
			before := sess.tenant.GetUsedBytes()
			if got := sess.send("HINCRBY", "k", "f", tc.step).last(); got != "!ERR increment or decrement would overflow" {
				t.Fatalf("预期溢出错误，收到 %q", got)
			}
			if got := sess.send("HGET", "k", "f").last(); got != base || sess.tenant.GetUsedBytes() != before {
				t.Fatalf("溢出后原值或账目发生变化，得到 %q", got)
			}
		})
	}
}

func TestQuotaZAddDuplicateMemberAndInvalidScore(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	ts := sess.tenant
	want := keyBaseSize("k") + zsetMemberSize("m")
	ts.SetMemoryLimit(want)
	if got := sess.send("ZADD", "k", "1", "m", "2", "m").last(); got != "1" || ts.GetUsedBytes() != want || sumEstimatedKeys(ts) != want {
		t.Fatalf("重复成员计费错误，得到 %q，用量 %d", got, ts.GetUsedBytes())
	}
	ts.SetEvictionPolicy(EvictAllKeysLRU)
	for _, cmd := range [][]string{{"ZADD", "x", "1", "m", "NaN", "m"}, {"ZINCRBY", "x", "NaN", "m"}} {
		if r := sess.send(cmd...); len(r.errs) != 1 || ts.EvictedKeys() != 0 || ts.GetUsedBytes() != want {
			t.Fatalf("%s 的非法分值未被无副作用拒绝", cmd[0])
		}
	}
	if got := sess.send("ZSCORE", "k", "m").last(); got != "2" {
		t.Fatalf("重复成员未采用最后分值，得到 %q", got)
	}
}

func TestQuotaListNoopAndMoveNetCost(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	ts := sess.tenant
	ts.SetEvictionPolicy(EvictAllKeysRandom)
	sess.send("RPUSH", "k", "a")
	sess.send("EXPIRE", "k", "3600")
	sess.send("SET", "other", "v")
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	if got := sess.send("LINSERT", "k", "AFTER", "missing", "b").last(); got != "-1" || ts.GetUsedBytes() != before || ts.EvictedKeys() != 0 {
		t.Fatalf("未命中 pivot 不应淘汰，收到 %q", got)
	}
	// 目标键更长，源列表恰好清空，释放的 TTL 开销足以抵扣长度差。
	dst := strings.Repeat("d", len("k")+ttlOverheadBytes)
	if got := sess.send("LMOVE", "k", dst, "LEFT", "RIGHT").last(); got != "a" || ts.GetUsedBytes() != before || ts.EvictedKeys() != 0 || sumEstimatedKeys(ts) != before {
		t.Fatalf("搬运最后一个元素时净增量错误，收到 %q，用量 %d", got, ts.GetUsedBytes())
	}
}
