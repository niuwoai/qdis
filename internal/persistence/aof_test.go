package persistence

import (
	"os"
	"path/filepath"
	"testing"

	"qlite-redis/internal/redis"
)

func TestAOFReplayRestoresTenantAndRedisWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	manager := redis.NewTenantManager()
	aof := NewAOF(path, AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := aof.AppendTenantCreate("tenant-a", "secret", 4096, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}
	if err := aof.AppendRedis("tenant-a", 0, "SET", []string{"k", "v"}); err != nil {
		t.Fatalf("AppendRedis() error = %v", err)
	}
	if err := aof.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	replayManager := redis.NewTenantManager()
	replayAOF := NewAOF(path, AOFSyncAlways, replayManager)
	if err := replayAOF.Replay(); err != nil {
		t.Fatalf("Replay() error = %v", err)
	}

	tenant, err := replayManager.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	db := tenant.GetDB(0)
	tenant.RLock()
	got := db.GetStringKeys()["k"]
	tenant.RUnlock()
	if got != "v" {
		t.Fatalf("replayed value = %q, want v", got)
	}
}

func TestAOFRewriteDumpsRDBAndTruncatesLog(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	rdbPath := filepath.Join(dir, "dump.rdb")
	manager := redis.NewTenantManager()
	if err := manager.CreateTenant("tenant-a", "secret", 4096, 100, 100); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	if err := redis.ReplayCommand(manager, "tenant-a", 0, "SET", []string{"k", "v"}); err != nil {
		t.Fatalf("ReplayCommand() error = %v", err)
	}

	aof := NewAOF(aofPath, AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if err := aof.AppendTenantCreate("old-tenant", "old", 4096, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}
	rdb := NewRDB(rdbPath, 1, manager)

	if err := aof.Rewrite(rdb); err != nil {
		t.Fatalf("Rewrite() error = %v", err)
	}
	if err := aof.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	info, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if info.Size() != 0 {
		t.Fatalf("rewritten AOF size = %d, want 0", info.Size())
	}

	replayManager := redis.NewTenantManager()
	replayRDB := NewRDB(rdbPath, 1, replayManager)
	if err := replayRDB.Load(); err != nil {
		t.Fatalf("RDB Load() error = %v", err)
	}
	replayAOF := NewAOF(aofPath, AOFSyncAlways, replayManager)
	if err := replayAOF.Replay(); err != nil {
		t.Fatalf("AOF Replay() error = %v", err)
	}

	tenant, err := replayManager.GetTenant("tenant-a")
	if err != nil {
		t.Fatalf("GetTenant() error = %v", err)
	}
	db := tenant.GetDB(0)
	tenant.RLock()
	got := db.GetStringKeys()["k"]
	tenant.RUnlock()
	if got != "v" {
		t.Fatalf("replayed value = %q, want v", got)
	}
	if _, err := replayManager.GetTenant("old-tenant"); err != redis.ErrTenantNotFound {
		t.Fatalf("old tenant error = %v, want ErrTenantNotFound", err)
	}
}
