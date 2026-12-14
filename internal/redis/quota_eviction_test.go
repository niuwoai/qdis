package redis

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
)

func TestQuotaEvictionRejectsIncompletePlan(t *testing.T) {
	for _, policy := range []EvictionPolicy{EvictAllKeysLRU, EvictAllKeysRandom, EvictVolatileLRU, EvictVolatileRandom, EvictVolatileTTL} {
		t.Run(policy.String(), func(t *testing.T) {
			s, ts, db := evictionServer(t, 4096, policy)
			zrun(s, ts, db, "SADD", "s", "a")
			zrun(s, ts, db, "SET", "old", "v", "EX", "3600")
			before := ts.GetUsedBytes()
			ts.SetMemoryLimit(before)
			watch := new(txState)
			ts.watch.watch(watch, db.index, []string{"old", "s"})
			// 新成员本身小于上限，但唯一允许淘汰的键不足以腾出全部空间。
			ts.WithAOFBarrier(func() {
				r := zrun(s, ts, db, "SADD", "s", strings.Repeat("b", 128))
				if r.err != errMsgMemoryLimit {
					t.Fatalf("应拒绝写入，收到 %q", r.err)
				}
				if len(ts.DrainEvictions()) != 0 {
					t.Fatal("不完整的淘汰计划产生了 DEL 记录")
				}
			})
			if !db.KeyExists("old") || !db.KeyExists("s") || ts.EvictedKeys() != 0 || watch.dirty.Load() || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before {
				t.Fatal("空间不足时发生了部分淘汰或通知")
			}
		})
	}
}

func TestQuotaGeoAddAtomic(t *testing.T) {
	for _, policy := range []EvictionPolicy{EvictNone, EvictAllKeysLRU} {
		t.Run(policy.String(), func(t *testing.T) {
			s, ts, db := evictionServer(t, 4096, policy)
			requireStorageReply(t, s, db, "1", "GEOADD", "geo", "12", "45", "x")
			before := ts.GetUsedBytes()
			if before != sumEstimatedKeys(ts) {
				t.Fatal("GEOADD 建键计费错误")
			}
			ts.SetMemoryLimit(before)
			requireStorageReply(t, s, db, errMsgMemoryLimit, "GEOADD", "geo", "13", "46", "x", "14", "47", "y")
			requireStorageReply(t, s, db, "1", "ZCARD", "geo")
			requireStorageReply(t, s, db, "0", "GEOADD", "geo", "CH", "12", "45", "x")
			if ts.EvictedKeys() != 0 || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before {
				t.Fatal("GEOADD 拒写改变了源集合或账目")
			}
		})
	}
}

func TestQuotaStoreProtectsInputs(t *testing.T) {
	for _, tc := range []struct {
		setup [][]string
		store []string
	}{
		{[][]string{{"SADD", "a", "x"}, {"SADD", "b", "x"}}, []string{"SUNIONSTORE", "dst", "a", "b"}},
		{[][]string{{"ZADD", "a", "1", "x"}, {"ZADD", "b", "2", "x"}}, []string{"ZUNIONSTORE", "dst", "2", "a", "b"}},
		{[][]string{{"GEOADD", "a", "12", "45", "x"}}, []string{"GEOSEARCHSTORE", "dst", "a", "FROMMEMBER", "x", "BYRADIUS", "1", "km"}},
		{[][]string{{"RPUSH", "a", "x"}, {"SET", "weight:x", "2"}, {"HSET", "item:x", "v", "abc"}}, []string{"SORT", "a", "BY", "weight:*", "GET", "item:*->v", "STORE", "dst"}},
	} {
		for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
			t.Run(tc.store[0]+"/"+string(mode), func(t *testing.T) {
				s, ts, db := newStorageFixture(t, mode)
				ts.SetEvictionPolicy(EvictAllKeysLRU)
				for _, cmd := range tc.setup {
					if got := zrun(s, ts, db, cmd[0], cmd[1:]...); got.err != "" {
						t.Fatalf("%s 准备失败 %s", cmd[0], got.err)
					}
				}
				requireStorageReply(t, s, db, "OK", "SET", "dst", "v")
				before := ts.GetUsedBytes()
				ts.SetMemoryLimit(before)
				requireStorageReply(t, s, db, errMsgMemoryLimit, tc.store[0], tc.store[1:]...)
				requireStorageReply(t, s, db, "v", "GET", "dst")
				if ts.GetUsedBytes() != before || ts.EvictedKeys() != 0 || sumEstimatedKeys(ts) != before {
					t.Fatal("额度不足时错误淘汰依赖键或改变账目")
				}
				ts.SetMemoryLimit(1 << 20)
				requireStorageReply(t, s, db, "1", tc.store[0], tc.store[1:]...)
			})
		}
	}
}

func TestQuotaEvictionRoundLimitAndOverflow(t *testing.T) {
	s, ts, db := evictionServer(t, 1<<20, EvictAllKeysRandom)
	for i := 0; i <= evictionMaxRounds; i++ {
		if r := zrun(s, ts, db, "SET", fmt.Sprintf("key-%d", i), "v"); r.err != "" {
			t.Fatal(r.err)
		}
	}
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.hasRoomUnsafe(math.MaxInt64) || ts.hasRoomUnsafe(before) {
		t.Fatal("增量溢出或需要的候选超过轮次上限，应拒绝写入")
	}
	if ts.usedBytes != before || len(db.entries) != evictionMaxRounds+1 || ts.EvictedKeys() != 0 {
		t.Fatal("耗尽淘汰轮次时已删除了部分键")
	}
}

func TestQuotaEvictionProtectsOnlySpecifiedDBAndInvalidatesWatch(t *testing.T) {
	m := newTxManager(t)
	writer := newTxSession(t, m, "t")
	observer := newTxSession(t, m, "t")
	ts := writer.tenant
	ts.SetEvictionPolicy(EvictAllKeysLRU)
	writer.send("SADD", "s", "a")
	observer.send("SELECT", "1")
	observer.send("SET", "s", "old")
	observer.send("WATCH", "s")
	observer.send("MULTI")
	observer.send("SET", "later", "v")
	ts.SetMemoryLimit(ts.GetUsedBytes())
	log := &recordingAOF{}
	writer.s.SetAOF(log)
	if got := writer.send("SADD", "s", "b").last(); got != "1" {
		t.Fatalf("应淘汰另一逻辑库的同名键，收到 %q", got)
	}
	if got := writer.send("SCARD", "s").last(); got != "2" || ts.GetDB(1).KeyExists("s") || ts.EvictedKeys() != 1 || sumEstimatedKeys(ts) != ts.GetUsedBytes() {
		t.Fatalf("保护键内容或淘汰账目错误，集合大小 %q", got)
	}
	if got := observer.send("EXEC"); got.nulls != 1 || ts.GetDB(1).KeyExists("later") {
		t.Fatalf("淘汰未使另一库的 WATCH 失效，收到 %v", got.items)
	}
	records := journalEffects(t, log.snapshot())
	if len(records) != 2 || records[0].db != 1 || records[0].command != "DEL" || len(records[0].args) != 1 || records[0].args[0] != "s" || records[1].db != 0 || records[1].command != "SADD" {
		t.Fatalf("淘汰 DEL 应在原命令之前按库记录，得到 %v", records)
	}
}

func TestQuotaEvictionProtectsMultipleKeysAndFindsSparseTTL(t *testing.T) {
	s, ts, db := evictionServer(t, 1<<20, EvictVolatileTTL)
	for i := 0; i < 500; i++ {
		zrun(s, ts, db, "SET", fmt.Sprintf("permanent-%d", i), "v")
	}
	for _, key := range []string{"source", "destination", "victim"} {
		zrun(s, ts, db, "SET", key, "v", "EX", "3600")
	}
	ts.SetMemoryLimit(ts.GetUsedBytes())
	protected, victim := new(txState), new(txState)
	ts.watch.watch(protected, 0, []string{"source", "destination"})
	ts.watch.watch(victim, 0, []string{"victim"})
	ts.mu.Lock()
	ok := ts.hasRoomExceptUnsafe(1, db, "source", "destination", "source")
	ts.mu.Unlock()
	if !ok || ts.EvictedKeys() != 1 || db.KeyExists("victim") || !victim.dirty.Load() || protected.dirty.Load() || !db.KeyExists("source") || !db.KeyExists("destination") {
		t.Fatal("未正确排除依赖键，或 WATCH 收到了错误通知")
	}
}

func TestQuotaEvictionPropagationInExecAndLua(t *testing.T) {
	for _, mode := range []string{"EXEC", "EVAL"} {
		t.Run(mode, func(t *testing.T) {
			sess := newTxSession(t, newTxManager(t), "t")
			ts := sess.tenant
			ts.SetEvictionPolicy(EvictAllKeysLRU)
			ts.SetMemoryLimit(keyBaseSize("a") + setMemberSize("v"))
			if got := sess.send("SADD", "a", "v").last(); got != "1" {
				t.Fatalf("初始集合创建失败，收到 %q", got)
			}
			log := &recordingAOF{}
			sess.s.SetAOF(log)
			var result *txConn
			if mode == "EXEC" {
				sess.send("MULTI")
				sess.send("SADD", "b", "v")
				sess.send("SADD", "c", "v")
				result = sess.send("EXEC")
			} else {
				result = sess.send("EVAL", `redis.call("SADD", KEYS[1], "v") return redis.call("SADD", KEYS[2], "v")`, "2", "b", "c")
			}
			if len(result.errs) != 0 || result.last() != "1" || !ts.GetDB(0).KeyExists("c") || ts.GetKeyCount() != 1 || ts.EvictedKeys() != 2 {
				t.Fatalf("子命令写入或淘汰失败，收到 %v", result.items)
			}
			entries := journalEffects(t, log.snapshot())
			want := [][2]string{{"DEL", "a"}, {"SADD", "b"}, {"DEL", "b"}, {"SADD", "c"}}
			if len(entries) != len(want) {
				t.Fatalf("AOF 记录数错误，得到 %v", entries)
			}
			for i, pair := range want {
				if entries[i].command != pair[0] || len(entries[i].args) == 0 || entries[i].args[0] != pair[1] {
					t.Fatalf("子命令淘汰传播次序错误，得到 %v", entries)
				}
			}
		})
	}
}

func TestQuotaEvictionCollectionScope(t *testing.T) {
	s, ts, db := evictionServer(t, keyBaseSize("a")+1, EvictAllKeysRandom)
	write := func(key string) {
		t.Helper()
		if r := zrun(s, ts, db, "SET", key, "v"); r.err != "" {
			t.Fatal(r.err)
		}
	}
	write("a")
	// 模拟提前返回，未消费的记录不能串入下一条命令。
	ts.WithAOFBarrier(func() { write("b") })
	if len(ts.DrainEvictions()) != 0 {
		t.Fatal("顺序锁释放后仍持有没有消费者的记录")
	}
	ts.WithAOFBarrier(func() {
		for _, pair := range [][2]string{{"c", "b"}, {"d", "c"}} {
			write(pair[0])
			got := ts.DrainEvictions()
			if len(got) != 1 || got[0].key != pair[1] || got[0].db != 0 || len(ts.DrainEvictions()) != 0 {
				t.Fatalf("事务或脚本子命令应只取出自己的淘汰记录，得到 %v", got)
			}
		}
	})
	write("e")
	if len(ts.DrainEvictions()) != 0 {
		t.Fatal("离开 AOF 顺序锁后仍在收集淘汰记录")
	}
}

// 跨库的两个磁盘键和一个内存集合必须一起淘汰才能放下新值。
func TestQuotaDiskEvictionBatch(t *testing.T) {
	s, ts, db := evictionServer(t, 4096, EvictAllKeysRandom)
	ts.diskKVBase = t.TempDir()
	if err := ts.SetStorageMode(StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	other := ts.GetDB(1)
	for _, current := range []*RedisDB{db, other} {
		if r := zrun(s, ts, current, "SET", "k", "v"); r.err != "" {
			t.Fatal(r.err)
		}
	}
	if r := zrun(s, ts, db, "SADD", "s", "a"); r.err != "" {
		t.Fatal(r.err)
	}
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	watch := new(txState)
	ts.watch.watch(watch, 0, []string{"s", "k"})
	member := strings.Repeat("m", int(before-keyBaseSize("z")-zsetMemberSize("")))
	// 只对临时目录注入打开失败，确保连同内存集合在内的整个计划都未生效。
	store := ts.diskKV
	if err := store.close(); err != nil {
		t.Fatal(err)
	}
	oldPath := store.path
	store.path = oldPath + "\x00"
	r := zrun(s, ts, db, "ZADD", "z", "1", member)
	store.path = oldPath
	if ts.StorageError() == nil {
		t.Fatal("磁盘错误未锁定后续写入")
	}
	// 原句柄保持拒写。用新句柄核对磁盘未被部分修改，再检查正常淘汰。
	store = &tenantDiskKV{path: oldPath}
	ts.diskKV = store
	if r.err == "" || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before || ts.GetKeyCount() != 3 || ts.EvictedKeys() != 0 || watch.dirty.Load() {
		t.Fatal("磁盘打开失败后存在部分淘汰")
	}
	for _, current := range []*RedisDB{db, other} {
		if raw, err := store.get(current.index, "k"); err != nil || string(raw) != "v" {
			t.Fatalf("磁盘原值发生变化，库 %d，报错 %v", current.index, err)
		}
	}
	if r := zrun(s, ts, db, "ZADD", "z", "1", member); r.err != "" || ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before || ts.GetKeyCount() != 1 || ts.EvictedKeys() != 3 || !watch.dirty.Load() {
		t.Fatalf("重新执行完整计划失败，报错 %q", r.err)
	}
	for _, current := range []*RedisDB{db, other} {
		if raw, err := store.get(current.index, "k"); err != nil || raw != nil {
			t.Fatalf("淘汰后磁盘仍有残留，库 %d，报错 %v", current.index, err)
		}
	}
}

func TestQuotaWithoutAOFDoesNotRetainEvictions(t *testing.T) {
	const limit, writes = 4096, 10000
	s, ts, _ := evictionServer(t, limit, EvictAllKeysLRU)
	c := newAuthedConn("t")
	for i := range writes {
		s.dispatch(c, makeCommand("SET", fmt.Sprintf("key%05d", i), "value"))
		if c.err != "" {
			t.Fatal(c.err)
		}
	}
	live, used, evicted := ts.GetKeyCount(), ts.GetUsedBytes(), ts.EvictedKeys()
	t.Logf("live=%d used=%d evicted=%d pending=%d", live, used, evicted, len(ts.pendingEvictions))
	if evicted == 0 || int64(live)+evicted != writes || used > limit || used != sumEstimatedKeys(ts) || ts.pendingEvictions != nil {
		t.Fatal("淘汰记录泄漏或配额记账不一致")
	}
}

func TestQuotaEvictionConcurrentCollection(t *testing.T) {
	const workers, count = 6, 100
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("AOF=%t", enabled), func(t *testing.T) {
			s, ts, _ := evictionServer(t, keyBaseSize("0000")+1, EvictAllKeysRandom)
			log := &recordingAOF{}
			if enabled {
				s.SetAOF(log)
			}
			var wg sync.WaitGroup
			for worker := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					conn := newAuthedConn("t")
					for n := range count {
						s.dispatch(conn, makeCommand("SET", fmt.Sprintf("%04d", worker*count+n), "v"))
						if conn.err != "" {
							t.Errorf("并发写入失败，收到 %q", conn.err)
							return
						}
					}
				}()
			}
			wg.Wait()
			if ts.EvictedKeys() != workers*count-1 || ts.GetKeyCount() != 1 || ts.GetUsedBytes() != sumEstimatedKeys(ts) || ts.pendingEvictions != nil {
				t.Fatalf("并发写入后淘汰计数错误或残留记录，淘汰 %d，残留 %d", ts.EvictedKeys(), len(ts.pendingEvictions))
			}
			if !enabled {
				return
			}
			entries := journalEffects(t, log.snapshot())
			if len(entries) != workers*count*2-1 {
				t.Fatalf("记录数 %d 与成功写入及淘汰次数不符", len(entries))
			}
			for i := 1; i < len(entries); i += 2 {
				if entries[i].command != "DEL" || entries[i-1].command != "SET" || entries[i].args[0] != entries[i-1].args[0] || entries[i+1].command != "SET" {
					t.Fatalf("第 %d 条淘汰记录与命令顺序不一致", i)
				}
			}
		})
	}
}
