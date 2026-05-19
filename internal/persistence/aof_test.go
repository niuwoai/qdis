package persistence

import (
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
