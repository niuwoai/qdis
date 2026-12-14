package redis

import (
	"slices"
	"strconv"
	"testing"
)

func TestScanCollectionMutation(t *testing.T) {
	for _, tc := range []struct {
		cmd, remove string
		width       int
	}{
		{"HSCAN", "HDEL", 2}, {"SSCAN", "SREM", 1}, {"ZSCAN", "ZREM", 2},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			s, ts, db := newStorageFixture(t, StorageModeMemory)
			add := func(name, value string) {
				switch tc.cmd {
				case "HSCAN":
					run(s, ts, db, "HSET", "data", name, value)
				case "SSCAN":
					run(s, ts, db, "SADD", "data", name)
				case "ZSCAN":
					run(s, ts, db, "ZADD", "data", value, name)
				}
			}
			const size = 128
			for i := 0; i < size; i++ {
				add(strconv.Itoa(i), strconv.Itoa(i))
			}
			cursor, page := scanPage(t, s, db, tc.cmd, "data", "0", "COUNT", "2")
			if cursor == "0" || len(page) != 2*tc.width {
				t.Fatalf("首批返回有误 %q %v", cursor, page)
			}
			seen := map[string]bool{page[0]: true, page[tc.width]: true}
			removed := []string{page[0], "1", "3"}
			run(s, ts, db, tc.remove, append([]string{"data"}, removed...)...)
			add("added", "50")
			add("0", "999") // 更新现有值或分值不能把成员移出未检查前缀
			for cursor != "0" {
				cursor, page = scanPage(t, s, db, tc.cmd, "data", cursor, "COUNT", "7")
				for i := 0; i < len(page); i += tc.width {
					if slices.Contains(removed, page[i]) || (page[i] == "0" && tc.width == 2 && page[i+1] != "999") {
						t.Fatalf("删除或更新后仍返回旧值 %q", page)
					}
					seen[page[i]] = true
				}
			}
			for i := 0; i < size; i++ {
				name := strconv.Itoa(i)
				if !slices.Contains(removed, name) && !seen[name] {
					t.Fatalf("遗漏持续存在成员 %q", name)
				}
			}
			if ts.GetUsedBytes() != sumEstimatedKeys(ts) {
				t.Fatal("更新后内存账目漂移")
			}
		})
	}
}

func TestScanDuringStoreReplacement(t *testing.T) {
	s, ts, db := newStorageFixture(t, StorageModeMemory)
	for i := 0; i < 100; i++ {
		run(s, ts, db, "SADD", "s", strconv.Itoa(i))
	}
	run(s, ts, db, "SADD", "other", "new", "0")
	cursor, seen := scanPage(t, s, db, "SSCAN", "s", "0", "COUNT", "31")
	if got, _ := run(s, ts, db, "SUNIONSTORE", "s", "s", "other"); got != "101" {
		t.Fatalf("覆盖并集返回 %q", got)
	}
	run(s, ts, db, "SREM", "s", "new")
	for cursor != "0" {
		var page []string
		cursor, page = scanPage(t, s, db, "SSCAN", "s", cursor, "COUNT", "7")
		seen = append(seen, page...)
	}
	for i := 0; i < 100; i++ {
		if !slices.Contains(seen, strconv.Itoa(i)) {
			t.Fatalf("覆盖并集后遗漏成员 %d", i)
		}
	}
}

func TestScanIndexReplacementAndRecovery(t *testing.T) {
	s, ts, db := newStorageFixture(t, StorageModeMemory)
	for _, key := range []string{"copy", "renamed", "stored", "restored"} {
		run(s, ts, db, "SET", key, "old", "EX", "3600")
	}
	run(s, ts, db, "HSETNX", "h", "f", "a")
	run(s, ts, db, "HINCRBY", "h", "i", "2")
	run(s, ts, db, "HINCRBYFLOAT", "h", "d", "1.5")
	run(s, ts, db, "SADD", "s", "a", "b", "c")
	run(s, ts, db, "ZADD", "z", "1", "a", "2", "b")
	cursor, first := scanPage(t, s, db, "SCAN", "", "0", "COUNT", "3")
	if len(first) != 3 || cursor == "0" {
		t.Fatalf("首批返回有误 %q %q", cursor, first)
	}
	payload, _ := run(s, ts, db, "DUMP", "z")
	run(s, ts, db, "COPY", "h", "copy", "REPLACE")
	run(s, ts, db, "HDEL", "h", "f")
	run(s, ts, db, "SUNIONSTORE", "stored", "s")
	run(s, ts, db, "RENAME", "s", "renamed")
	run(s, ts, db, "RESTORE", "restored", "0", payload, "REPLACE")
	next, keys := scanPage(t, s, db, "SCAN", "", cursor)
	if next != "0" || sortedItems(keys) != "copy,renamed,restored,stored" {
		t.Fatalf("整值覆盖遗漏目标 %q %q", next, keys)
	}
	run(s, ts, db, "SMOVE", "renamed", "other", "a")
	run(s, ts, db, "SPOP", "stored")
	for _, tc := range []struct {
		cmd, key string
		count    int
	}{
		{"HSCAN", "copy", 6}, {"HSCAN", "h", 4}, {"SSCAN", "stored", 2},
		{"SSCAN", "renamed", 2}, {"SSCAN", "other", 1}, {"ZSCAN", "restored", 4},
	} {
		if _, got := scanPage(t, s, db, tc.cmd, tc.key, "0"); len(got) != tc.count {
			t.Fatalf("%s %s 返回 %q", tc.cmd, tc.key, got)
		}
	}
	if ts.GetUsedBytes() != sumEstimatedKeys(ts) {
		t.Fatal("整值覆盖后内存账目漂移")
	}
	run(s, ts, db, "FLUSHDB")
	if ts.GetUsedBytes() != 0 || db.GetKeyCount() != 0 {
		t.Fatal("清库未释放集合")
	}
}

func TestScanStoreAndMove(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, ts, db := newStorageFixture(t, mode)
			requireStorageReply(t, s, db, "OK", "SET", "sorted", "old", "EX", "60")
			requireStorageReply(t, s, db, "OK", "SET", "union", "old", "EX", "60")
			requireStorageReply(t, s, db, "1", "ZADD", "geo", "2", "old")
			requireStorageReply(t, s, db, "2", "SADD", "s", "2", "1")
			requireStorageReply(t, s, db, "1", "ZADD", "z", "1", "m")
			cursor, _ := scanPage(t, s, db, "SCAN", "", "0", "COUNT", "2")
			requireStorageReply(t, s, db, "2", "SORT", "s", "STORE", "sorted")
			requireStorageReply(t, s, db, "1", "ZUNIONSTORE", "union", "1", "z")
			requireStorageReply(t, s, db, "1", "GEOSEARCHSTORE", "geo", "z", "FROMMEMBER", "m", "BYRADIUS", "10", "km")
			if next, keys := scanPage(t, s, db, "SCAN", "", cursor); next != "0" || sortedItems(keys) != "geo,sorted,union" {
				t.Fatalf("覆盖已有目标后游标 %q，结果 %v", next, keys)
			}
			requireStorageReply(t, s, db, "1", "MOVE", "union", "1")
			if _, items := scanPage(t, s, ts.GetDB(1), "ZSCAN", "union", "0"); !slices.Equal(items, []string{"m", "1"}) {
				t.Fatalf("跨库移动后结果 %q", items)
			}
			if sumEstimatedKeys(ts) != ts.GetUsedBytes() || len(db.ttlKeys) != 0 {
				t.Fatal("覆盖后 TTL 或内存账目不一致")
			}
		})
	}
}

func TestScanIndexPersistence(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(strconv.FormatBool(legacy), func(t *testing.T) {
			s, ts, db := newStorageFixture(t, StorageModeMemory)
			hash := map[string]string{"": "empty", "x\x00\xff": "binary"}
			set := map[string]struct{}{"": {}, "x\x00\xff": {}}
			z := SortedSetFromMap(map[string]float64{"": 1, "x\x00\xff": 2})
			ts.mu.Lock()
			if legacy {
				db.SetKeys(map[string]string{"h": "hash", "s": "set", "z": "zset"})
				db.SetHashKeys(map[string]map[string]string{"h": hash})
				db.SetSetKeys(map[string]map[string]struct{}{"s": set})
				db.SetSortedsetKeys(map[string]*SortedSet{"z": z})
				ts.SetUsedBytesUnsafe(ts.EstimateMemory("h", hash) + ts.EstimateMemory("s", set) + ts.EstimateMemory("z", z))
			} else {
				for _, item := range []PersistenceEntry{
					{Key: "h", Type: "hash", Hash: hash},
					{Key: "s", Type: "set", Set: set},
					{Key: "z", Type: "zset", ZSet: z},
				} {
					if !db.LoadEntryForPersistence(item) {
						ts.mu.Unlock()
						t.Fatalf("恢复 %s 失败", item.Key)
					}
				}
			}
			ts.mu.Unlock()
			for cmd, key := range map[string]string{"HSCAN": "h", "SSCAN": "s", "ZSCAN": "z"} {
				cursor, first := scanPage(t, s, db, cmd, key, "0", "COUNT", "1")
				next, second := scanPage(t, s, db, cmd, key, cursor, "COUNT", "1")
				if cursor == "0" || next != "0" || len(first) == 0 || len(second) == 0 || first[0] == second[0] {
					t.Fatalf("恢复后 %s 返回 %q %q", cmd, first, second)
				}
			}
			ts.mu.Lock()
			err := db.ResetForPersistence(0)
			ts.mu.Unlock()
			if err != nil || ts.GetUsedBytes() != 0 || db.GetKeyCount() != 0 {
				t.Fatalf("恢复重置有误 %v", err)
			}
		})
	}
}

func TestScanSetQuotaAtIndexThreshold(t *testing.T) {
	s, ts, db := newStorageFixture(t, StorageModeMemory)
	for i := 0; i < linearScanIndexLimit; i++ {
		run(s, ts, db, "SADD", "dst", strconv.Itoa(i))
	}
	run(s, ts, db, "SADD", "src", "x", "y")
	before := ts.GetUsedBytes()
	ts.SetMemoryLimit(before)
	if got, _ := run(s, ts, db, "SMOVE", "src", "dst", "x"); got != errMsgMemoryLimit {
		t.Fatalf("跨越阈值应受配额保护，得到 %q", got)
	}
	if ts.GetUsedBytes() != before || sumEstimatedKeys(ts) != before {
		t.Fatal("拒绝写入后内存账目改变")
	}
	ts.SetMemoryLimit(before + scanMemberOverheadBytes)
	if got, _ := run(s, ts, db, "SMOVE", "src", "dst", "x"); got != "1" {
		t.Fatalf("达到阈值应允许迁移，得到 %q", got)
	}
	for _, args := range [][]string{
		{"SMOVE", "dst", "dst", "x"}, {"SPOP", "dst", "2"},
		{"SADD", "dst", "x", "x"}, {"SREM", "dst", "0", "1"}, {"FLUSHALL"},
	} {
		run(s, ts, db, args[0], args[1:]...)
		if got, want := ts.GetUsedBytes(), sumEstimatedKeys(ts); got != want {
			t.Fatalf("%v 后用量 %d，预期 %d", args, got, want)
		}
	}
}

func TestScanIndexShrinksAndClearsTail(t *testing.T) {
	idx := indexMap(make(map[string]string))
	for i := 0; i < 1000; i++ {
		idx.put(strconv.Itoa(i), "")
	}
	for i := 0; i < 999; i++ {
		idx.remove(strconv.Itoa(i))
	}
	if idx.positions != nil || cap(idx.names) > linearScanIndexLimit || !slices.Equal(idx.names, []string{"999"}) {
		t.Fatalf("索引未缩容或保留了错误成员 %v", idx.names)
	}
	for _, name := range idx.names[1:cap(idx.names)] {
		if name != "" {
			t.Fatalf("尾槽仍持有 %q", name)
		}
	}
	idx.remove("999")
	if idx.names != nil || idx.positions != nil || len(idx.dict) != 0 {
		t.Fatal("最后一个成员移除后仍持有索引")
	}
}
