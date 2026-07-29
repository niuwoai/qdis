package persistence

import (
	"encoding/json"
	"os"
	"path/filepath"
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

func TestCollectTenantDataDeepCopiesStreamFields(t *testing.T) {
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
	snapshot := rdb.collectTenantData("tenant-a")
	fields[1] = "mutated"

	got := snapshot.data.Databases[0].StreamKeys["events"].Entries[0].Fields[1]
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

func TestCollectTenantDataCeilsSubsecondTTL(t *testing.T) {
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
	snapshot := rdb.collectTenantData("tenant-a")

	got := snapshot.data.Databases[0].TTL["short"]
	if got != 1 {
		t.Fatalf("saved TTL = %d, want 1", got)
	}
}
