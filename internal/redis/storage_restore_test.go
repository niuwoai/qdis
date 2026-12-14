package redis

import (
	"encoding/binary"
	"hash/crc64"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestStorageSelfCopyRejected(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, mode)
			requireStorageReply(t, s, db, "OK", "SET", "src", "\x00\xff\x80A", "PX", "60000")
			before, expiry, old := tenant.GetUsedBytes(), db.ttlKeys["src"], db.entries["src"]
			for _, args := range [][]string{{"src", "src"}, {"src", "src", "REPLACE"}, {"absent", "absent", "REPLACE"}} {
				requireStorageReply(t, s, db, "ERR source and destination objects are the same", "COPY", args...)
			}
			requireStorageReply(t, s, db, "\x00\xff\x80A", "GET", "src")
			if db.entries["src"] != old || before != tenant.GetUsedBytes() || expiry != db.ttlKeys["src"] || len(db.order) != 1 || tenant.StorageError() != nil {
				t.Fatal("同名复制失败后源键状态发生变化")
			}
		})
	}
}

func mustStorageDump(t *testing.T, p dumpPayload) string {
	t.Helper()
	raw, err := encodeDump(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestStorageRestoreRejectedWithoutMutation(t *testing.T) {
	malformed := []struct {
		name string
		data dumpPayload
	}{
		{"unknown", dumpPayload{Type: "unknown"}},
		{"invalid stream id", dumpPayload{Type: "stream", Stream: &dumpStream{LastID: "bad", MaxDeletedID: "0-0"}}},
		{"malformed fields", dumpPayload{Type: "stream", Stream: &dumpStream{LastID: "1-0", MaxDeletedID: "0-0", Entries: []dumpStreamEntry{{ID: "1-0", Fields: []string{"odd"}}}}}},
		{"orphan pending", dumpPayload{Type: "stream", Stream: &dumpStream{LastID: "1-0", MaxDeletedID: "0-0", Groups: []dumpGroup{{LastDelivered: "1-0", Pending: []dumpPending{{ID: "1-0", Consumer: []byte("missing")}}}}}}},
		{"duplicate member", dumpPayload{Type: "set", Set: []string{"a", "a"}}},
		{"nan score", dumpPayload{Type: "zset", ZSet: map[string]float64{"x": math.NaN()}}},
	}
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, mode)
			requireStorageReply(t, s, db, "OK", "SET", "k", "old", "EX", "60")
			before, expiry, old := tenant.GetUsedBytes(), db.ttlKeys["k"], db.entries["k"]
			tenant.SetMemoryLimit(before)
			check := func() {
				t.Helper()
				requireStorageReply(t, s, db, "old", "GET", "k")
				if db.entries["k"] != old || before != tenant.GetUsedBytes() || expiry != db.ttlKeys["k"] || len(db.order) != 1 || tenant.StorageError() != nil || tenant.EvictedKeys() != 0 {
					t.Fatal("恢复被拒绝时改变了值、TTL、索引或账目")
				}
			}
			for _, tc := range malformed {
				t.Run(tc.name, func(t *testing.T) {
					requireStorageReply(t, s, db, errMsgDumpFormat, "RESTORE", "k", "0", mustStorageDump(t, tc.data), "REPLACE")
					check()
				})
			}
			payload := mustStorageDump(t, dumpPayload{Type: "string", Str: "new"})
			requireStorageReply(t, s, db, "ERR DUMP payload version or checksum are wrong", "RESTORE", "k", "0", payload[1:], "REPLACE")
			requireStorageReply(t, s, db, "ERR Invalid TTL value, out of range", "RESTORE", "k", strconv.FormatInt(math.MaxInt64, 10), payload, "REPLACE")
			requireStorageReply(t, s, db, "BUSYKEY Target key name already exists.", "RESTORE", "k", "0", payload)
			check()
			large := mustStorageDump(t, dumpPayload{Type: "list", List: []string{strings.Repeat("v", 512)}})
			requireStorageReply(t, s, db, errMsgMemoryLimit, "RESTORE", "k", "0", large, "REPLACE")
			if mode == StorageModeMemory {
				largeStr := mustStorageDump(t, dumpPayload{Type: "string", Str: strings.Repeat("v", 512)})
				requireStorageReply(t, s, db, errMsgMemoryLimit, "RESTORE", "k", "0", largeStr, "REPLACE")
			}
			// 新列表本身能放下，加上 TTL 正好超出一个字节。等额覆盖无需双份额度。
			withTTL := mustStorageDump(t, dumpPayload{Type: "list", List: []string{"new"}})
			tenant.SetMemoryLimit(keyBaseSize("k") + listElementSize("new") + ttlOverheadBytes - 1)
			requireStorageReply(t, s, db, errMsgMemoryLimit, "RESTORE", "k", "30000", withTTL, "REPLACE")
			check()
			tenant.SetMemoryLimit(before)
			requireStorageReply(t, s, db, "OK", "RESTORE", "k", "30000", payload, "REPLACE")
			requireStorageReply(t, s, db, "new", "GET", "k")
			if tenant.GetUsedBytes() != before || db.ttlKeys["k"] == expiry || db.ttlKeys["k"] == 0 {
				t.Fatal("等额替换的 TTL 或账目不正确")
			}
			requireStorageReply(t, s, db, "OK", "RESTORE", "k", "0", payload, "REPLACE")
			if db.entries["k"].hasTTL() || tenant.GetUsedBytes() != before-ttlOverheadBytes {
				t.Fatal("无 TTL 替换后未退还 TTL 的开销")
			}
		})
	}
}

func TestStorageDumpBinaryAndGroupsRoundTrip(t *testing.T) {
	const first = "\x00\xff\x80A"
	const second = "\x00\xfe\x81A"
	for _, mode := range []StorageMode{StorageModeMemory, StorageModeDiskKV} {
		t.Run(string(mode), func(t *testing.T) {
			s, tenant, db := newStorageFixture(t, mode)
			requireStorageReply(t, s, db, "OK", "SET", "string", first)
			requireStorageReply(t, s, db, "OK", "SET", "empty", "")
			requireStorageReply(t, s, db, "3", "RPUSH", "list", first, second, "")
			requireStorageReply(t, s, db, "2", "SADD", "set", first, second)
			requireStorageReply(t, s, db, "2", "HSET", "hash", first, second, second, first)
			requireStorageReply(t, s, db, "2", "ZADD", "zset", "1.25", first, "-1.5", second)
			requireStorageReply(t, s, db, "1-0", "XADD", "stream", "1-0", first, second)
			requireStorageReply(t, s, db, "2-0", "XADD", "stream", "2-0", second, first, first, second)
			requireStorageReply(t, s, db, "OK", "XGROUP", "CREATE", "stream", first, "0-0", "ENTRIESREAD", "0")
			requireStorageReply(t, s, db, "OK", "XGROUP", "CREATE", "stream", second, "0-0")
			run(s, tenant, db, "XREADGROUP", "GROUP", first, second, "STREAMS", "stream", ">")
			run(s, tenant, db, "XCLAIM", "stream", first, first, "0", "2-0", "RETRYCOUNT", "7", "TIME", "100")
			requireStorageReply(t, s, db, "1", "XDEL", "stream", "1-0")
			for _, key := range []string{"string", "empty", "list", "set", "hash", "zset", "stream"} {
				payload, null := run(s, tenant, db, "DUMP", key)
				if null || len(payload) <= dumpFooterLen {
					t.Fatalf("%s 未生成有效载荷", key)
				}
				target := key + ":restored"
				before := tenant.GetUsedBytes()
				requireStorageReply(t, s, db, "OK", "RESTORE", target, "0", payload)
				if tenant.GetUsedBytes()-before != db.estimateKeyMemoryUnsafe(target) {
					t.Fatalf("%s 恢复后的账目与完整成本不符", key)
				}
				// 有序集合的树含比较函数，只比较用户可见的成员和分值。
				if key == "zset" {
					z, ok := db.zsetVal(target)
					if !ok || !reflect.DeepEqual(z.ToMap(), map[string]float64{first: 1.25, second: -1.5}) {
						t.Fatal("有序集合往返后成员或分值不一致")
					}
					continue
				}
				src, ok := db.cloneValue(key, db.entries[key])
				dst, restored := db.cloneValue(target, db.entries[target])
				if !ok || !restored || !reflect.DeepEqual(src, dst) {
					t.Fatalf("%s 往返后内容不一致", key)
				}
			}
			requireStorageReply(t, s, db, first, "GET", "string:restored")
			requireStorageReply(t, s, db, "", "GET", "empty:restored")
			st, _ := db.streamVal("stream:restored")
			group := st.Groups[first]
			if group == nil || !group.EntriesReadValid || group.EntriesRead != 2 || len(group.Pending) != 2 || len(group.Consumers) != 2 || st.Groups[second].EntriesReadValid {
				t.Fatal("消费组进度或待确认列表丢失")
			}
			p := group.Pending[StreamID{Ms: 2}]
			if p == nil || p.Consumer != first || p.DeliveryCount != 7 || p.DeliveryTime != 100 {
				t.Fatal("认领后的投递状态未保留")
			}
			requireStorageReply(t, s, db, "1", "XACK", "stream:restored", first, "2-0")
			original, _ := db.streamVal("stream")
			if len(original.Groups[first].Pending) != 2 || len(group.Consumers[first].Pending) != 0 {
				t.Fatal("恢复后待确认列表共享或反向索引错误")
			}
		})
	}
}

func TestStorageRestoreLegacyDump(t *testing.T) {
	s, _, db := newStorageFixture(t, StorageModeMemory)
	// 独立构造历史 v1 数据，避免用当前编码器验证自身。
	body := []byte(`{"t":"string","s":"历史值\u0000"}`)
	body = binary.LittleEndian.AppendUint16(body, 1)
	body = binary.LittleEndian.AppendUint64(body, crc64.Checksum(body, dumpCRCTable))
	requireStorageReply(t, s, db, "OK", "RESTORE", "legacy", "0", string(body))
	requireStorageReply(t, s, db, "历史值\x00", "GET", "legacy")
}
