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
	fields := map[string]string{"field": "original"}
	db.SetKeys(map[string]string{"events": "stream"})
	db.SetStreamKeys(map[string]*redis.Stream{
		"events": &redis.Stream{Entries: []redis.StreamEntry{{ID: "1-0", Fields: fields}}},
	})
	tenant.Unlock()
	manager.SetTenant(tenant)
	defer manager.DeleteTenant("tenant-a")

	rdb := NewRDB(filepath.Join(t.TempDir(), "dump.rdb"), 1, manager)
	snapshot := rdb.collectTenantData("tenant-a")
	fields["field"] = "mutated"

	got := snapshot.data.Databases[0].StreamKeys["events"][0].Fields["field"]
	if got != "original" {
		t.Fatalf("snapshot stream field = %q, want original", got)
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
