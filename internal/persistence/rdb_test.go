package persistence

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

func TestNewRDBDefaultsNonPositiveInterval(t *testing.T) {
	rdb := NewRDB("dump.rdb", 0, redis.NewTenantManager())

	if rdb.interval != 5*time.Minute {
		t.Fatalf("interval = %s, want 5m", rdb.interval)
	}
}

func TestLoadFallsBackToBackupWhenPrimaryIsCorrupt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")
	valid := RDBFormat{
		Version:  1,
		DumpedAt: time.Now(),
		Tenants: map[string]TenantData{
			"tenant-a": {
				Password:         "secret",
				MemoryLimitBytes: 1024,
				QPSLimit:         10,
				TPSLimit:         5,
			},
		},
	}
	data, err := json.Marshal(valid)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	if err := os.WriteFile(path, []byte("{broken"), 0644); err != nil {
		t.Fatalf("WriteFile(primary) error = %v", err)
	}
	if err := os.WriteFile(backupPath(path), data, 0644); err != nil {
		t.Fatalf("WriteFile(backup) error = %v", err)
	}

	manager := redis.NewTenantManager()
	rdb := NewRDB(path, 1, manager)
	if err := rdb.Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	tenant, err := manager.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	if !tenant.CheckPassword("secret") {
		t.Fatal("loaded tenant password mismatch")
	}
}

func TestCollectTenantWriteSnapshotDeepCopiesStreamFields(t *testing.T) {
	manager := redis.NewTenantManager()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1024, 10, 5)
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	fields := []string{"field", "original"}
	db.SetKeys(map[string]string{"events": "stream"})
	db.SetStreamKeys(map[string]*redis.Stream{
		"events": {
			Entries: []redis.StreamEntry{{ID: redis.StreamID{Ms: 1}, Fields: fields}},
			LastID:  redis.StreamID{Ms: 1},
		},
	})
	tenant.Unlock()
	manager.SetTenant(tenant)
	defer manager.DeleteTenant("tenant-a")

	rdb := NewRDB(filepath.Join(t.TempDir(), "dump.rdb"), 1, manager)
	snapshot := rdb.collectTenantWriteSnapshot("tenant-a")
	fields[1] = "mutated"

	got := snapshot.databases[0].streamKeys["events"].Entries[0].Fields[1]
	if got != "original" {
		t.Fatalf("snapshot stream field = %q, want original", got)
	}
}

// 消费组状态必须随快照一起落盘再还原。丢了它的后果是静默的：
// 消费者重启后 PEL 为空，以为一切都已确认，那批未处理的消息再也没人管。
func TestStreamSnapshotRoundTripsGroups(t *testing.T) {
	src := &redis.Stream{
		Entries: []redis.StreamEntry{
			{ID: redis.StreamID{Ms: 5, Seq: 0}, Fields: []string{"a", "1", "b", "2"}},
			{ID: redis.StreamID{Ms: 6, Seq: 0}, Fields: []string{"c", "3"}},
		},
		LastID:       redis.StreamID{Ms: 6},
		MaxDeletedID: redis.StreamID{Ms: 3},
		EntriesAdded: 9,
		Groups: map[string]*redis.StreamGroup{
			"g1": {
				Name:          "g1",
				LastDelivered: redis.StreamID{Ms: 5},
				EntriesRead:   1,
				Pending: map[redis.StreamID]*redis.StreamPending{
					{Ms: 5}: {ID: redis.StreamID{Ms: 5}, Consumer: "c1", DeliveryTime: 1700, DeliveryCount: 2},
				},
				Consumers: map[string]*redis.StreamConsumer{
					"c1": {Name: "c1", SeenTime: 1800, ActiveTime: 1750, Pending: map[redis.StreamID]struct{}{}},
				},
			},
		},
	}

	got := streamFromData(streamToData(src))

	if got.LastID != src.LastID || got.MaxDeletedID != src.MaxDeletedID || got.EntriesAdded != src.EntriesAdded {
		t.Fatalf("流元信息未往返：%+v", got)
	}
	// 字段顺序必须原样保留，这正是从 map 改成切片要解决的问题
	if len(got.Entries) != 2 || got.Entries[0].Fields[0] != "a" || got.Entries[0].Fields[2] != "b" {
		t.Fatalf("字段顺序未保留：%+v", got.Entries)
	}
	g, ok := got.Groups["g1"]
	if !ok {
		t.Fatal("消费组丢失")
	}
	if g.LastDelivered != (redis.StreamID{Ms: 5}) || g.EntriesRead != 1 {
		t.Fatalf("组游标未往返：%+v", g)
	}
	p, has := g.Pending[redis.StreamID{Ms: 5}]
	if !has || p.Consumer != "c1" || p.DeliveryCount != 2 || p.DeliveryTime != 1700 {
		t.Fatalf("PEL 未往返：%+v", g.Pending)
	}
	// 消费者的待确认索引由 PEL 反建，不单独存盘
	if c := g.Consumers["c1"]; c == nil || len(c.Pending) != 1 {
		t.Fatalf("消费者待确认索引未重建：%+v", g.Consumers)
	}
}

func TestCollectTenantWriteSnapshotCeilsSubsecondTTL(t *testing.T) {
	manager := redis.NewTenantManager()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1024, 10, 5)
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(map[string]string{"short": "string"})
	db.SetStringKeys(map[string]string{"short": "value"})
	db.SetTTL(map[string]time.Time{"short": time.Now().Add(500 * time.Millisecond)})
	tenant.Unlock()
	manager.SetTenant(tenant)
	defer manager.DeleteTenant("tenant-a")

	rdb := NewRDB(filepath.Join(t.TempDir(), "dump.rdb"), 1, manager)
	snapshot := rdb.collectTenantWriteSnapshot("tenant-a")

	got := snapshot.databases[0].ttl["short"]
	if got != 1 {
		t.Fatalf("saved TTL = %d, want 1", got)
	}
}

func TestStreamingSnapshotRoundTripsAllDataTypes(t *testing.T) {
	manager := redis.NewTenantManager()
	defer manager.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<30, 800, 400)
	tenant.SetEvictionPolicy(redis.EvictAllKeysLRU)
	tenant.Lock()
	db := tenant.GetDBForPersistence(3)
	db.SetKeys(map[string]string{
		"text":    "string",
		"profile": "hash",
		"queue":   "list",
		"tags":    "set",
		"scores":  "zset",
		"events":  "stream",
	})
	db.SetStringKeys(map[string]string{"text": "<line>\n世界"})
	db.SetHashKeys(map[string]map[string]string{"profile": {"name": "alice", "role": "admin"}})
	db.SetListKeys(map[string]*redis.List{"queue": redis.ListFromSlice([]string{"first", "second"})})
	db.SetSetKeys(map[string]map[string]struct{}{"tags": {"red": {}, "blue": {}}})
	db.SetSortedsetKeys(map[string]*redis.SortedSet{"scores": redis.SortedSetFromMap(map[string]float64{"alice": 1.5, "bob": 2})})
	db.SetStreamKeys(map[string]*redis.Stream{
		"events": {
			Entries:      []redis.StreamEntry{{ID: redis.StreamID{Ms: 10}, Fields: []string{"kind", "created"}}},
			LastID:       redis.StreamID{Ms: 10},
			MaxDeletedID: redis.StreamID{Ms: 2},
			EntriesAdded: 3,
			Groups: map[string]*redis.StreamGroup{
				"workers": {
					Name:             "workers",
					LastDelivered:    redis.StreamID{Ms: 10},
					EntriesRead:      1,
					EntriesReadValid: true,
					Pending: map[redis.StreamID]*redis.StreamPending{
						{Ms: 10}: {ID: redis.StreamID{Ms: 10}, Consumer: "worker-1", DeliveryTime: 100, DeliveryCount: 2},
					},
					Consumers: map[string]*redis.StreamConsumer{
						"worker-1": {Name: "worker-1", SeenTime: 200, ActiveTime: 150},
					},
				},
			},
		},
	})
	db.SetTTL(map[string]time.Time{"text": time.Now().Add(30 * time.Second)})
	tenant.Unlock()
	manager.SetTenant(tenant)

	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, manager).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if len(raw) < len(rdbBinaryMagic)+2 || !bytes.Equal(raw[:len(rdbBinaryMagic)], rdbBinaryMagic[:]) {
		t.Fatalf("snapshot magic = %q, want %q", raw[:min(len(raw), len(rdbBinaryMagic))], rdbBinaryMagic)
	}

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(path, 1, restored).Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	roundTrip := NewRDB(path, 1, restored).collectTenantWriteSnapshot("tenant-a")
	if roundTrip == nil {
		t.Fatal("restored tenant missing")
	}
	roundTripDB := roundTrip.databases[3]
	if got := string(roundTripDB.stringKeys["text"]); got != "<line>\n世界" {
		t.Fatalf("string value = %q", got)
	}
	if roundTripDB.hashKeys["profile"]["name"] != "alice" ||
		len(roundTripDB.listKeys["queue"]) != 2 ||
		len(roundTripDB.setKeys["tags"]) != 2 ||
		roundTripDB.sortedsetKeys["scores"]["bob"] != 2 ||
		len(roundTripDB.streamKeys["events"].Groups) != 1 {
		t.Fatalf("round-trip data mismatch: %+v", roundTripDB)
	}
	if seconds := roundTripDB.ttl["text"]; seconds < 1 || seconds > 30 {
		t.Fatalf("TTL = %d, want 1..30", seconds)
	}
}

func TestStreamingSnapshotDoesNotReviveExpiredKey(t *testing.T) {
	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 100, 100)
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(map[string]string{"live": "string", "expired": "string"})
	db.SetStringKeys(map[string]string{"live": "kept", "expired": "must-not-return"})
	db.SetTTL(map[string]time.Time{"expired": time.Now().Add(-time.Second)})
	tenant.Unlock()
	source.SetTenant(tenant)

	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(path, 1, restored).Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	loadedTenant, err := restored.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	loadedDB := loadedTenant.GetDBForPersistence(0)
	if !loadedDB.KeyExists("live") {
		t.Fatal("live key missing after round trip")
	}
	if loadedDB.KeyExists("expired") {
		t.Fatal("expired key revived as a permanent key after round trip")
	}
}

func TestStreamingSnapshotReusesLargeStringBuffer(t *testing.T) {
	manager := redis.NewTenantManager()
	defer manager.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<30, 10, 5)
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(map[string]string{"large": "string"})
	db.SetStringKeys(map[string]string{"large": strings.Repeat("x", 4<<20)})
	tenant.Unlock()
	manager.SetTenant(tenant)

	var entryView []byte
	tenant.RLock()
	db.VisitForPersistence(func(item redis.PersistenceEntry) {
		if item.Key == "large" {
			entryView = item.StringBytes
		}
	})
	tenant.RUnlock()

	snapshot := NewRDB(filepath.Join(t.TempDir(), "dump.rdb"), 1, manager).
		collectTenantWriteSnapshot("tenant-a")
	snapshotView := snapshot.databases[0].stringKeys["large"]
	if len(entryView) == 0 || len(snapshotView) != len(entryView) {
		t.Fatalf("large value lengths = entry %d snapshot %d", len(entryView), len(snapshotView))
	}
	if &snapshotView[0] != &entryView[0] {
		t.Fatal("streaming snapshot deep-copied the large string buffer")
	}
}

type maxWriteRecorder struct {
	maxWrite int
	writes   int
	total    int64
}

func (w *maxWriteRecorder) Write(data []byte) (int, error) {
	if len(data) > w.maxWrite {
		w.maxWrite = len(data)
	}
	w.writes++
	w.total += int64(len(data))
	return len(data), nil
}

func TestJSONStringEncodingIsBoundedAndMatchesMarshal(t *testing.T) {
	crossBoundary := strings.Repeat("a", jsonStringChunkBytes-1) + "界<&\n"
	var encoded bytes.Buffer
	if err := writeJSONStringChunks(&encoded, crossBoundary); err != nil {
		t.Fatalf("writeJSONStringChunks() error = %v", err)
	}
	want, err := json.Marshal(crossBoundary)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	if !bytes.Equal(encoded.Bytes(), want) {
		t.Fatal("chunked string encoding differs from encoding/json")
	}

	binaryValue := append(bytes.Repeat([]byte("b"), jsonStringChunkBytes-1), []byte{0xe7, 0x95, 0x8c, 0xff, '<'}...)
	encoded.Reset()
	if err := writeJSONByteStringChunks(&encoded, binaryValue); err != nil {
		t.Fatalf("writeJSONByteStringChunks() error = %v", err)
	}
	want, err = json.Marshal(string(binaryValue))
	if err != nil {
		t.Fatalf("Marshal(binary) error = %v", err)
	}
	if !bytes.Equal(encoded.Bytes(), want) {
		t.Fatal("chunked byte-string encoding differs from encoding/json")
	}

	large := bytes.Repeat([]byte("<&\"\n"), 2<<20)
	recorder := &maxWriteRecorder{}
	if err := writeJSONByteStringChunks(recorder, large); err != nil {
		t.Fatalf("writeJSONByteStringChunks() error = %v", err)
	}
	const maximumEncodedChunk = jsonStringChunkBytes*6 + 16
	if recorder.maxWrite > maximumEncodedChunk {
		t.Fatalf("largest write = %d, want <= %d", recorder.maxWrite, maximumEncodedChunk)
	}
	if recorder.writes < len(large)/jsonStringChunkBytes {
		t.Fatalf("write count = %d, expected chunked output", recorder.writes)
	}
}

func TestJSONByteStringEncodingDoesNotAllocatePerValue(t *testing.T) {
	value := bytes.Repeat([]byte("0123456789abcdef"), 128)
	allocations := testing.AllocsPerRun(1000, func() {
		if err := writeJSONByteStringChunks(io.Discard, value); err != nil {
			t.Fatalf("writeJSONByteStringChunks() error = %v", err)
		}
	})
	if allocations != 0 {
		t.Fatalf("writeJSONByteStringChunks allocations = %.3f/op, want 0", allocations)
	}
}

func TestStreamingDumpKeepsPreviousSnapshotAsBackup(t *testing.T) {
	manager := redis.NewTenantManager()
	defer manager.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	manager.SetTenant(tenant)
	path := filepath.Join(t.TempDir(), "dump.rdb")
	rdb := NewRDB(path, 1, manager)

	setPersistedString(tenant, "version", "one")
	if err := rdb.Dump(); err != nil {
		t.Fatalf("first Dump() error = %v", err)
	}
	setPersistedString(tenant, "version", "two")
	if err := rdb.Dump(); err != nil {
		t.Fatalf("second Dump() error = %v", err)
	}

	if got := readSnapshotString(t, path, "version"); got != "two" {
		t.Fatalf("primary value = %q, want two", got)
	}
	if got := readSnapshotString(t, backupPath(path), "version"); got != "one" {
		t.Fatalf("backup value = %q, want one", got)
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary snapshot still exists: %v", err)
	}
}

func TestAtomicStreamFailureDoesNotReplacePrimary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := os.WriteFile(path, []byte("stable"), 0644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	sentinel := errors.New("encode failed")
	err := writeAtomicWithBackupFunc(path, func(writer io.Writer) error {
		if _, writeErr := io.WriteString(writer, "partial"); writeErr != nil {
			return writeErr
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("writeAtomicWithBackupFunc() error = %v, want sentinel", err)
	}
	data, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatalf("ReadFile() error = %v", readErr)
	}
	if string(data) != "stable" {
		t.Fatalf("primary = %q, want stable", data)
	}
	if _, statErr := os.Stat(path + ".tmp"); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("temporary snapshot still exists: %v", statErr)
	}
}

func setPersistedString(tenant *redis.TenantStore, key, value string) {
	tenant.Lock()
	defer tenant.Unlock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(map[string]string{key: "string"})
	db.SetStringKeys(map[string]string{key: value})
}

func readSnapshotString(t *testing.T, path, key string) string {
	t.Helper()
	manager := redis.NewTenantManager()
	defer manager.Close()
	rdb := NewRDB(path, 1, manager)
	if err := rdb.Load(); err != nil {
		t.Fatalf("Load(%q) error = %v", path, err)
	}
	snapshot := rdb.collectTenantWriteSnapshot("tenant-a")
	if snapshot == nil {
		t.Fatalf("tenant-a missing from %q", path)
	}
	return string(snapshot.databases[0].stringKeys[key])
}
