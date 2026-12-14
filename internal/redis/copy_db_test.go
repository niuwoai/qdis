package redis

import (
	"testing"
)

func TestCopyDBStorageAndOptions(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, tenant, src := newStorageFixture(t, mode)
			dst := tenant.GetDB(1)
			const value = "\x00\xff\x80b"
			requireStorageReply(t, s, src, "OK", "SET", "k", value, "PX", "60000")
			for _, tc := range []struct {
				opts []string
				want string
			}{
				{[]string{"DB"}, errMsgSyntax},
				{[]string{"DB", "01"}, errMsgNotInteger},
				{[]string{"DB", "+1"}, errMsgNotInteger},
				{[]string{"DB", "-1"}, "ERR DB index is out of range"},
				{[]string{"DB", "16"}, "ERR DB index is out of range"},
				{[]string{"DB", "0", "REPLACE"}, "ERR source and destination objects are the same"},
				{[]string{"dB", "1"}, "1"},
				{[]string{"DB", "1"}, "0"},
				{[]string{"REPLACE", "DB", "2", "DB", "1"}, "1"},
			} {
				requireStorageReply(t, s, src, tc.want, "COPY", append([]string{"k", "k"}, tc.opts...)...)
			}
			if dst.ttlKeys["k"] == 0 || dst.ttlKeys["k"] != src.ttlKeys["k"] || tenant.GetDB(2).KeyExists("k") {
				t.Fatal("跨库复制没有保留绝对到期时间或写入了错误的库")
			}
			requireStorageReply(t, s, dst, value, "GET", "k")
			requireStorageReply(t, s, src, "OK", "SET", "k", "new")
			requireStorageReply(t, s, dst, value, "GET", "k")
			requireStorageReply(t, s, src, "1", "COPY", "k", "k", "DB", "1", "REPLACE")
			requireStorageReply(t, s, dst, "new", "GET", "k")
			requireStorageReply(t, s, dst, "-1", "PTTL", "k")
			requireStorageReply(t, s, src, "1", "RPUSH", "list", "a")
			requireStorageReply(t, s, src, "1", "COPY", "list", "k", "REPLACE", "DB", "1")
			requireStorageReply(t, s, dst, "2", "RPUSH", "k", "b")
			requireStorageReply(t, s, src, "1", "LLEN", "list")
			if tenant.GetUsedBytes() != sumEstimatedKeys(tenant) {
				t.Fatal("跨库替换后配额不符")
			}
		})
	}
}

func TestCopyDBWatchAndReplay(t *testing.T) {
	m := newTxManager(t)
	writer := newTxSession(t, m, "t")
	log := &recordingAOF{}
	writer.s.SetAOF(log)
	checkTxFrame(t, writer, "+OK\r\n", "SET", "src", "value")
	checkTxFrame(t, writer, "+OK\r\n", "SELECT", "1")
	checkTxFrame(t, writer, "+OK\r\n", "SET", "dst", "old")
	checkTxFrame(t, writer, "+OK\r\n", "SELECT", "0")
	var watchers []*txSession
	for _, db := range []string{"0", "1", "2"} {
		w := newTxSession(t, m, "t")
		w.send("SELECT", db)
		w.send("WATCH", "src", "dst")
		w.send("MULTI")
		w.send("PING")
		watchers = append(watchers, w)
	}
	checkTxFrame(t, writer, ":0\r\n", "COPY", "src", "dst", "DB", "1")
	if len(log.snapshot()) != 2 || getConnCtx(watchers[1].conn).tx.dirty.Load() {
		t.Fatal("未执行的复制写入了日志或使监视键失效")
	}
	checkTxFrame(t, writer, "+OK\r\n", "MULTI")
	checkTxFrame(t, writer, "+QUEUED\r\n", "COPY", "src", "dst", "DB", "1", "REPLACE")
	checkTxFrame(t, writer, "*1\r\n:1\r\n", "EXEC")
	for db, w := range watchers {
		if got := w.send("EXEC").nulls; (got == 1) != (db == 1) {
			t.Fatalf("库 %d 事务中止结果错误", db)
		}
	}
	restored := newTxManager(t)
	for _, e := range log.snapshot() {
		if err := ReplayCommand(restored, e.instanceID, e.db, e.command, e.args); err != nil {
			t.Fatal(err)
		}
	}
	probe := newTxSession(t, restored, "t")
	checkTxFrame(t, probe, "$5\r\nvalue\r\n", "GET", "src")
	checkTxFrame(t, probe, "$-1\r\n", "GET", "dst")
	probe.send("SELECT", "1")
	checkTxFrame(t, probe, "$5\r\nvalue\r\n", "GET", "dst")
}

func TestCopyDBProtectsSourceAndTarget(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, mode)
			target := tenant.GetDB(1)
			tenant.SetEvictionPolicy(EvictAllKeysLRU)
			requireStorageReply(t, s, db, "1", "RPUSH", "src", "value")
			requireStorageReply(t, s, target, "OK", "SET", "dst", "v")
			used := tenant.GetUsedBytes()
			tenant.SetMemoryLimit(used)
			requireStorageReply(t, s, db, errMsgMemoryLimit, "COPY", "src", "dst", "DB", "1", "REPLACE")
			requireStorageReply(t, s, db, "1", "LLEN", "src")
			requireStorageReply(t, s, target, "v", "GET", "dst")
			if tenant.GetUsedBytes() != used || tenant.EvictedKeys() != 0 {
				t.Fatal("额度不足的跨库复制改变了账目或淘汰了键")
			}
		})
	}
}
