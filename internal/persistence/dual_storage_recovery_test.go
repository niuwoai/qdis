package persistence

import (
	"os"
	"path/filepath"
	"testing"

	"qlite-redis/internal/redis"
)

func TestDualStorageTenantsRecoverFromRDBAndAOF(t *testing.T) {
	dir := t.TempDir()
	rdbPath := filepath.Join(dir, "dump.rdb")
	aofPath := filepath.Join(dir, "appendonly.aof")

	source := redis.NewTenantManager()
	if err := source.CreateTenantWithStorageMode("memory-tenant", "memory-secret", 1<<20, 100, 100, redis.StorageModeMemory); err != nil {
		t.Fatal(err)
	}
	if err := source.CreateTenantWithStorageMode("disk-tenant", "disk-secret", 1<<20, 100, 100, redis.StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	for _, tenantID := range []string{"memory-tenant", "disk-tenant"} {
		if err := redis.ReplayCommand(source, tenantID, 0, "SET", []string{"before-snapshot", tenantID + "-rdb"}); err != nil {
			t.Fatal(err)
		}
		if err := redis.ReplayCommand(source, tenantID, 0, "HSET", []string{"profile", "source", tenantID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := NewRDB(rdbPath, 1, source).Dump(); err != nil {
		t.Fatal(err)
	}

	aof := NewAOF(aofPath, AOFSyncAlways, source)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   string
		mode redis.StorageMode
	}{
		{id: "memory-tenant", mode: redis.StorageModeMemory},
		{id: "disk-tenant", mode: redis.StorageModeDiskKV},
	} {
		aof.Lock()
		err := aof.AppendTenantCreateWithStorageLocked(tc.id, tc.id+"-secret", 1<<20, 100, 100, tc.mode)
		aof.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		if err := aof.AppendRedis(tc.id, 0, "SET", []string{"after-snapshot", tc.id + "-aof"}); err != nil {
			t.Fatal(err)
		}
		if err := aof.AppendRedis(tc.id, 0, "RPUSH", []string{"events", "replayed"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	source.Close()

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(rdbPath, 1, restored).Load(); err != nil {
		t.Fatal(err)
	}
	if err := NewAOF(aofPath, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
	assertRecoveredTenant(t, restored, "memory-tenant", redis.StorageModeMemory, true)
	assertRecoveredTenant(t, restored, "disk-tenant", redis.StorageModeDiskKV, true)
}

func TestDualStorageTenantsRecoverWhenAOFHasTornTail(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	source := redis.NewTenantManager()
	aof := NewAOF(aofPath, AOFSyncAlways, source)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   string
		mode redis.StorageMode
	}{
		{id: "memory-tenant", mode: redis.StorageModeMemory},
		{id: "disk-tenant", mode: redis.StorageModeDiskKV},
	} {
		aof.Lock()
		err := aof.AppendTenantCreateWithStorageLocked(tc.id, tc.id+"-secret", 1<<20, 100, 100, tc.mode)
		aof.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		if err := aof.AppendRedis(tc.id, 0, "SET", []string{"after-snapshot", tc.id + "-aof"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	source.Close()

	f, err := os.OpenFile(aofPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"type":"redis","instance_id":"disk-tenant","command":"SET","args":["torn"`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewAOF(aofPath, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatalf("Replay() should ignore only a torn final record: %v", err)
	}
	assertRecoveredTenant(t, restored, "memory-tenant", redis.StorageModeMemory, false)
	assertRecoveredTenant(t, restored, "disk-tenant", redis.StorageModeDiskKV, false)
}

func TestAOFReplayRejectsTerminatedCorruptRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	if err := os.WriteFile(path, []byte("{not-json}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	manager := redis.NewTenantManager()
	defer manager.Close()
	if err := NewAOF(path, AOFSyncAlways, manager).Replay(); err == nil {
		t.Fatal("Replay() accepted a newline-terminated corrupt record")
	}
}

func assertRecoveredTenant(t *testing.T, manager *redis.TenantManager, tenantID string, wantMode redis.StorageMode, wantSnapshot bool) {
	t.Helper()
	tenant, err := manager.GetTenant(tenantID)
	if err != nil {
		t.Fatal(err)
	}
	if tenant.StorageMode() != wantMode {
		t.Fatalf("%s storage mode = %q, want %q", tenantID, tenant.StorageMode(), wantMode)
	}
	tenant.RLock()
	db := tenant.GetDBForPersistence(0)
	strings := db.GetStringKeys()
	hashes := db.GetHashKeys()
	lists := db.GetListKeys()
	tenant.RUnlock()
	if got := strings["after-snapshot"]; got != tenantID+"-aof" {
		t.Fatalf("%s AOF string = %q", tenantID, got)
	}
	if wantSnapshot {
		if got := strings["before-snapshot"]; got != tenantID+"-rdb" {
			t.Fatalf("%s RDB string = %q", tenantID, got)
		}
		if profile := hashes["profile"]; profile == nil || profile["source"] != tenantID {
			t.Fatalf("%s RDB hash = %#v", tenantID, profile)
		}
		if events := lists["events"]; events == nil || events.Len() != 1 {
			t.Fatalf("%s AOF list = %#v", tenantID, events)
		} else if got, _ := events.At(0); got != "replayed" {
			t.Fatalf("%s AOF list item = %q", tenantID, got)
		}
	}
}
