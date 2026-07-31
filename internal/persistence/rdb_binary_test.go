package persistence

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

func TestBinarySnapshotHasVersionMarker(t *testing.T) {
	manager := redis.NewTenantManager()
	defer manager.Close()
	manager.SetTenant(redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5))

	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, manager).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if len(data) < len(rdbBinaryMagic)+2 {
		t.Fatalf("snapshot length = %d, want header", len(data))
	}
	if !bytes.Equal(data[:len(rdbBinaryMagic)], rdbBinaryMagic[:]) {
		t.Fatalf("magic = %q, want %q", data[:len(rdbBinaryMagic)], rdbBinaryMagic)
	}
	if version := binary.LittleEndian.Uint16(data[len(rdbBinaryMagic):]); version != rdbBinaryVersion {
		t.Fatalf("version = %d, want %d", version, rdbBinaryVersion)
	}
}

func TestBinarySnapshotRoundTripsArbitraryBytes(t *testing.T) {
	binaryString := func(label string) string {
		return label + string([]byte{0x00, 0xff, 0xfe, 0x80})
	}
	tenantID := binaryString("tenant-")
	password := binaryString("password-")
	stringKey := binaryString("string-key-")
	hashKey := binaryString("hash-key-")
	listKey := binaryString("list-key-")
	setKey := binaryString("set-key-")
	zsetKey := binaryString("zset-key-")
	streamKey := binaryString("stream-key-")
	stringValue := binaryString("string-value-")
	hashField := binaryString("hash-field-")
	hashValue := binaryString("hash-value-")
	listValue := binaryString("list-value-")
	setMember := binaryString("set-member-")
	zsetMember := binaryString("zset-member-")
	streamField := binaryString("stream-field-")
	streamValue := binaryString("stream-value-")
	groupName := binaryString("group-")
	consumerName := binaryString("consumer-")

	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore(tenantID, password, 1<<30, 800, 400)
	tenant.Lock()
	db := tenant.GetDBForPersistence(7)
	db.SetKeys(map[string]string{
		stringKey: persistenceTypeString,
		hashKey:   persistenceTypeHash,
		listKey:   persistenceTypeList,
		setKey:    persistenceTypeSet,
		zsetKey:   persistenceTypeZSet,
		streamKey: persistenceTypeStream,
	})
	db.SetStringKeys(map[string]string{stringKey: stringValue})
	db.SetHashKeys(map[string]map[string]string{hashKey: {hashField: hashValue}})
	db.SetListKeys(map[string]*redis.List{listKey: redis.ListFromSlice([]string{listValue})})
	db.SetSetKeys(map[string]map[string]struct{}{setKey: {setMember: {}}})
	db.SetSortedsetKeys(map[string]*redis.SortedSet{
		zsetKey: redis.SortedSetFromMap(map[string]float64{zsetMember: 42.5}),
	})
	db.SetStreamKeys(map[string]*redis.Stream{
		streamKey: {
			Entries: []redis.StreamEntry{{
				ID:     redis.StreamID{Ms: 10},
				Fields: []string{streamField, streamValue},
			}},
			LastID:       redis.StreamID{Ms: 10},
			MaxDeletedID: redis.StreamID{Ms: 3},
			EntriesAdded: 2,
			Groups: map[string]*redis.StreamGroup{
				groupName: {
					Name:          groupName,
					LastDelivered: redis.StreamID{Ms: 10},
					Pending: map[redis.StreamID]*redis.StreamPending{
						{Ms: 10}: {
							ID:            redis.StreamID{Ms: 10},
							Consumer:      consumerName,
							DeliveryTime:  100,
							DeliveryCount: 2,
						},
					},
					Consumers: map[string]*redis.StreamConsumer{
						consumerName: {
							Name:       consumerName,
							SeenTime:   200,
							ActiveTime: 150,
						},
					},
				},
			},
		},
	})
	tenant.Unlock()
	source.SetTenant(tenant)

	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	restored := redis.NewTenantManager()
	defer restored.Close()
	rdb := NewRDB(path, 1, restored)
	if err := rdb.Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	loadedTenant, err := restored.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	if !loadedTenant.CheckPassword(password) {
		t.Fatal("binary tenant password changed during round trip")
	}
	snapshot := rdb.collectTenantWriteSnapshot(tenantID)
	if snapshot == nil {
		t.Fatal("restored tenant missing")
	}
	loaded := snapshot.databases[7]
	assertSameBytes(t, "string key/value", string(loaded.stringKeys[stringKey]), stringValue)
	assertSameBytes(t, "hash field/value", loaded.hashKeys[hashKey][hashField], hashValue)
	assertSameBytes(t, "list element", loaded.listKeys[listKey][0], listValue)
	if members := loaded.setKeys[setKey]; len(members) != 1 || members[0] != setMember {
		t.Fatalf("set member bytes changed: %q", members)
	}
	if score := loaded.sortedsetKeys[zsetKey][zsetMember]; score != 42.5 {
		t.Fatalf("sorted-set member score = %v, want 42.5", score)
	}
	stream := loaded.streamKeys[streamKey]
	assertSameBytes(t, "stream field", stream.Entries[0].Fields[0], streamField)
	assertSameBytes(t, "stream value", stream.Entries[0].Fields[1], streamValue)
	if len(stream.Groups) != 1 || stream.Groups[0].Name != groupName {
		t.Fatalf("stream group bytes changed: %+v", stream.Groups)
	}
	if len(stream.Groups[0].Consumers) != 1 || stream.Groups[0].Consumers[0].Name != consumerName {
		t.Fatalf("stream consumer bytes changed: %+v", stream.Groups[0].Consumers)
	}
	if len(stream.Groups[0].Pending) != 1 || stream.Groups[0].Pending[0].Consumer != consumerName {
		t.Fatalf("stream pending consumer bytes changed: %+v", stream.Groups[0].Pending)
	}
}

func TestBinarySnapshotRoundTripsDiskKVTenant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dump.rdb")
	source := redis.NewTenantManager()
	if err := source.CreateTenantWithStorageMode("disk-tenant", "secret", 1<<20, 100, 100, redis.StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	if err := redis.ReplayCommand(source, "disk-tenant", 0, "SET", []string{"session", "disk-value"}); err != nil {
		t.Fatal(err)
	}
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}
	source.Close()

	target := redis.NewTenantManager()
	defer target.Close()
	if err := NewRDB(path, 1, target).Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	tenant, err := target.GetTenant("disk-tenant")
	if err != nil {
		t.Fatal(err)
	}
	if tenant.StorageMode() != redis.StorageModeDiskKV {
		t.Fatalf("storage mode = %q", tenant.StorageMode())
	}
	tenant.RLock()
	got := tenant.GetDBForPersistence(0).GetStringKeys()["session"]
	tenant.RUnlock()
	if got != "disk-value" {
		t.Fatalf("restored value = %q", got)
	}
}

func TestBinarySnapshotUsesAbsoluteExpiration(t *testing.T) {
	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(map[string]string{"short-lived": persistenceTypeString})
	db.SetStringKeys(map[string]string{"short-lived": "value"})
	db.SetTTL(map[string]time.Time{"short-lived": time.Now().Add(200 * time.Millisecond)})
	tenant.Unlock()
	source.SetTenant(tenant)

	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}
	time.Sleep(250 * time.Millisecond)

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(path, 1, restored).Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	loadedTenant, err := restored.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	if loadedTenant.GetDBForPersistence(0).KeyExists("short-lived") {
		t.Fatal("expired key was extended and revived during v2 load")
	}
}

func TestBinaryChecksumFailureFallsBackWithoutPartialInstall(t *testing.T) {
	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	source.SetTenant(tenant)
	path := filepath.Join(t.TempDir(), "dump.rdb")
	rdb := NewRDB(path, 1, source)

	setPersistedString(tenant, "version", "backup")
	if err := rdb.Dump(); err != nil {
		t.Fatalf("first Dump() error = %v", err)
	}
	setPersistedString(tenant, "version", "primary")
	if err := rdb.Dump(); err != nil {
		t.Fatalf("second Dump() error = %v", err)
	}
	corruptSnapshotByte(t, path)

	target := redis.NewTenantManager()
	defer target.Close()
	if err := NewRDB(path, 1, target).Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	loaded := NewRDB(path, 1, target).collectTenantWriteSnapshot("tenant-a")
	if got := string(loaded.databases[0].stringKeys["version"]); got != "backup" {
		t.Fatalf("loaded value = %q, want backup", got)
	}
}

func TestFailedBinaryLoadLeavesExistingManagerUntouched(t *testing.T) {
	source := redis.NewTenantManager()
	defer source.Close()
	sourceTenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	source.SetTenant(sourceTenant)
	setPersistedString(sourceTenant, "version", "corrupt-source")
	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		t.Fatalf("Dump() error = %v", err)
	}
	corruptSnapshotByte(t, path)

	target := redis.NewTenantManager()
	defer target.Close()
	existing := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	target.SetTenant(existing)
	setPersistedString(existing, "version", "still-live")
	if err := NewRDB(path, 1, target).Load(); err == nil {
		t.Fatal("Load() succeeded for corrupt snapshot without backup")
	}
	snapshot := NewRDB(path, 1, target).collectTenantWriteSnapshot("tenant-a")
	if got := string(snapshot.databases[0].stringKeys["version"]); got != "still-live" {
		t.Fatalf("existing value = %q, want still-live", got)
	}
}

func TestLegacyJSONSnapshotStillLoads(t *testing.T) {
	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<20, 10, 5)
	tenant.Lock()
	db := tenant.GetDBForPersistence(4)
	db.SetKeys(map[string]string{
		"legacy-string": persistenceTypeString,
		"legacy-hash":   persistenceTypeHash,
		"legacy-list":   persistenceTypeList,
		"legacy-set":    persistenceTypeSet,
		"legacy-zset":   persistenceTypeZSet,
		"legacy-stream": persistenceTypeStream,
	})
	db.SetStringKeys(map[string]string{"legacy-string": "compatible"})
	db.SetHashKeys(map[string]map[string]string{"legacy-hash": {"field": "value"}})
	db.SetListKeys(map[string]*redis.List{
		"legacy-list": redis.ListFromSlice([]string{"a", "b"}),
	})
	db.SetSetKeys(map[string]map[string]struct{}{"legacy-set": {"member": {}}})
	db.SetSortedsetKeys(map[string]*redis.SortedSet{
		"legacy-zset": redis.SortedSetFromMap(map[string]float64{"member": 3.5}),
	})
	db.SetStreamKeys(map[string]*redis.Stream{
		"legacy-stream": {
			Entries: []redis.StreamEntry{{
				ID:     redis.StreamID{Ms: 9},
				Fields: []string{"field", "value"},
			}},
			LastID: redis.StreamID{Ms: 9},
		},
	})
	db.SetTTL(map[string]time.Time{"legacy-string": time.Now().Add(time.Minute)})
	tenant.Unlock()
	source.SetTenant(tenant)

	path := filepath.Join(t.TempDir(), "dump.rdb")
	sourceRDB := NewRDB(path, 1, source)
	if err := writeAtomicWithBackupFunc(path, sourceRDB.writeLegacyJSONSnapshot); err != nil {
		t.Fatalf("writeLegacyJSONSnapshot() error = %v", err)
	}

	target := redis.NewTenantManager()
	defer target.Close()
	targetRDB := NewRDB(path, 1, target)
	if err := targetRDB.Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	snapshot := targetRDB.collectTenantWriteSnapshot("tenant-a")
	loaded := snapshot.databases[4]
	if got := string(loaded.stringKeys["legacy-string"]); got != "compatible" {
		t.Fatalf("legacy value = %q, want compatible", got)
	}
	if loaded.hashKeys["legacy-hash"]["field"] != "value" ||
		len(loaded.listKeys["legacy-list"]) != 2 ||
		len(loaded.setKeys["legacy-set"]) != 1 ||
		loaded.sortedsetKeys["legacy-zset"]["member"] != 3.5 ||
		len(loaded.streamKeys["legacy-stream"].Entries) != 1 {
		t.Fatalf("legacy collections were not restored: %+v", loaded)
	}
	if seconds := loaded.ttl["legacy-string"]; seconds < 1 || seconds > 60 {
		t.Fatalf("legacy TTL = %d, want 1..60", seconds)
	}
}

func TestOriginalDBZeroJSONShapeStillLoads(t *testing.T) {
	format := RDBFormat{
		Version:  1,
		DumpedAt: time.Now(),
		Tenants: map[string]TenantData{
			"tenant-a": {
				Password:         "secret",
				MemoryLimitBytes: 1 << 20,
				QPSLimit:         10,
				TPSLimit:         5,
				StringKeys:       map[string]string{"old-key": "old-value"},
				HashKeys:         map[string]map[string]string{"old-hash": {"field": "value"}},
				TTL:              map[string]int64{"old-key": 30},
			},
		},
	}
	data, err := json.Marshal(format)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	target := redis.NewTenantManager()
	defer target.Close()
	rdb := NewRDB(path, 1, target)
	if err := rdb.Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	snapshot := rdb.collectTenantWriteSnapshot("tenant-a")
	loaded := snapshot.databases[0]
	if got := string(loaded.stringKeys["old-key"]); got != "old-value" {
		t.Fatalf("old db0 string = %q, want old-value", got)
	}
	if loaded.hashKeys["old-hash"]["field"] != "value" {
		t.Fatalf("old db0 hash = %+v", loaded.hashKeys["old-hash"])
	}
	if seconds := loaded.ttl["old-key"]; seconds < 1 || seconds > 30 {
		t.Fatalf("old db0 TTL = %d, want 1..30", seconds)
	}
}

func TestOwnedBytesStringDoesNotAllocateOrChangeBytes(t *testing.T) {
	value := []byte{0x00, 0xff, 0xfe, 'a'}
	var converted string
	allocations := testing.AllocsPerRun(1000, func() {
		converted = ownedBytesString(value)
	})
	if allocations != 0 {
		t.Fatalf("ownedBytesString allocations = %.3f/op, want 0", allocations)
	}
	if !bytes.Equal([]byte(converted), value) {
		t.Fatalf("converted bytes = %x, want %x", []byte(converted), value)
	}
}

func BenchmarkBinaryRDBLoad(b *testing.B) {
	const (
		keyCount  = 10_000
		valueSize = 256
	)
	source := redis.NewTenantManager()
	defer source.Close()
	tenant := redis.NewTenantStore("tenant-a", "secret", 1<<30, 10, 5)
	keys := make(map[string]string, keyCount)
	values := make(map[string]string, keyCount)
	value := strings.Repeat("x", valueSize)
	for index := 0; index < keyCount; index++ {
		key := fmt.Sprintf("key:%08d", index)
		keys[key] = persistenceTypeString
		values[key] = value
	}
	tenant.Lock()
	db := tenant.GetDBForPersistence(0)
	db.SetKeys(keys)
	db.SetStringKeys(values)
	tenant.Unlock()
	source.SetTenant(tenant)

	path := filepath.Join(b.TempDir(), "dump.rdb")
	if err := NewRDB(path, 1, source).Dump(); err != nil {
		b.Fatalf("Dump() error = %v", err)
	}
	stat, err := os.Stat(path)
	if err != nil {
		b.Fatalf("Stat() error = %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		target := redis.NewTenantManager()
		if err := NewRDB(path, 1, target).Load(); err != nil {
			target.Close()
			b.Fatalf("Load() error = %v", err)
		}
		target.Close()
	}
	b.StopTimer()
	b.ReportMetric(float64(stat.Size()), "snapshot-bytes")
}

func assertSameBytes(t *testing.T, label, got, want string) {
	t.Helper()
	if !bytes.Equal([]byte(got), []byte(want)) {
		t.Fatalf("%s = %x, want %x", label, []byte(got), []byte(want))
	}
}

func corruptSnapshotByte(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if len(data) < 32 {
		t.Fatalf("snapshot too small to corrupt: %d bytes", len(data))
	}
	// 只破坏 footer 中的 checksum，主体仍能完整解码；这同时验证 Load
	// 会等校验通过后才把临时 TenantStore 安装进线上 manager。
	data[len(data)-1] ^= 0x40
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
}
