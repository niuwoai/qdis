package persistence

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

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

func TestAOFReplayRestoresDiskKVModeAndValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	manager := redis.NewTenantManager()
	defer manager.Close()
	aof := NewAOF(path, AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	aof.Lock()
	err := aof.AppendTenantCreateWithStorageLocked("disk-tenant", "secret", 1<<20, 100, 100, redis.StorageModeDiskKV)
	aof.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendRedis("disk-tenant", 0, "SET", []string{"session", "aof-value"}); err != nil {
		t.Fatal(err)
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}

	replayed := redis.NewTenantManager()
	defer replayed.Close()
	if err := NewAOF(path, AOFSyncAlways, replayed).Replay(); err != nil {
		t.Fatal(err)
	}
	tenant, err := replayed.GetTenant("disk-tenant")
	if err != nil {
		t.Fatal(err)
	}
	if tenant.StorageMode() != redis.StorageModeDiskKV {
		t.Fatalf("storage mode = %q", tenant.StorageMode())
	}
	tenant.RLock()
	got := tenant.GetDBForPersistence(0).GetStringKeys()["session"]
	tenant.RUnlock()
	if got != "aof-value" {
		t.Fatalf("replayed value = %q", got)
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
	if err := aof.AppendTenantCreate("tenant-a", "secret", 4096, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}
	if err := aof.AppendRedis("tenant-a", 0, "SET", []string{"k", "v"}); err != nil {
		t.Fatalf("AppendRedis() error = %v", err)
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
	if info.Size() != aofBaseBytes {
		t.Fatalf("rewritten AOF size = %d, want only the %d-byte generation record", info.Size(), aofBaseBytes)
	}

	replayManager := pairTestManager(t)
	replayRDB := NewRDB(rdbPath, 1, replayManager)
	if err := replayRDB.LoadForAOF(aofPath); err != nil {
		t.Fatalf("RDB LoadForAOF() error = %v", err)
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
}

func TestGenerationHeaderCannotBeReplayedAsIncrement(t *testing.T) {
	paths := pairTestPaths(t)
	manager := pairTestManager(t)
	rdb := NewRDB(paths.rdb, 1, manager)
	requirePairOK(t, rdb.PreparePromotion(paths.aof))
	header := pairTestFile(t, paths.aof)
	if err := ApplyEntry(manager, AOFEntry{Type: aofBaseType}); err == nil {
		t.Fatal("duplicate replication header accepted as an increment")
	}
	requirePairOK(t, os.WriteFile(paths.aof, append(header, header...), 0600))
	requirePairOK(t, rdb.LoadForAOF(paths.aof))
	if err := NewAOF(paths.aof, AOFSyncAlways, manager).Replay(); err == nil {
		t.Fatal("generation header accepted outside the first line")
	}
}

func TestAOFRewriteAllowsWritesAfterBoundaryAndRetainsTail(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	rdbPath := filepath.Join(dir, "dump.rdb")
	manager := redis.NewTenantManager()
	defer manager.Close()
	if err := manager.CreateTenant("tenant-a", "secret", 1<<20, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	aof := NewAOF(aofPath, AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	if err := aof.AppendTenantCreate("tenant-a", "secret", 1<<20, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	if err := redis.ReplayCommand(manager, "tenant-a", 0, "RPUSH", []string{"events", "before"}); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendRedis("tenant-a", 0, "RPUSH", []string{"events", "before"}); err != nil {
		t.Fatal(err)
	}

	boundaryCaptured := make(chan struct{})
	resumeRewrite := make(chan struct{})
	tailCopyStarted := make(chan struct{})
	resumeTailCopy := make(chan struct{})
	var hookOnce sync.Once
	aof.rewriteBoundaryHook = func() {
		hookOnce.Do(func() { close(boundaryCaptured) })
		<-resumeRewrite
	}
	var tailHookOnce sync.Once
	aof.rewriteTailCopyHook = func(_, _ int64) {
		tailHookOnce.Do(func() { close(tailCopyStarted) })
		<-resumeTailCopy
	}
	rewriteDone := make(chan error, 1)
	go func() { rewriteDone <- aof.Rewrite(NewRDB(rdbPath, 1, manager)) }()
	select {
	case <-boundaryCaptured:
	case <-time.After(2 * time.Second):
		t.Fatal("rewrite did not capture its boundary")
	}

	writeDone := make(chan error, 1)
	go func() {
		aof.RLock()
		defer aof.RUnlock()
		if err := redis.ReplayCommand(manager, "tenant-a", 0, "RPUSH", []string{"events", "after"}); err != nil {
			writeDone <- err
			return
		}
		writeDone <- aof.AppendRedis("tenant-a", 0, "RPUSH", []string{"events", "after"})
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("online write blocked while rewrite folded the AOF prefix")
	}
	close(resumeRewrite)
	select {
	case <-tailCopyStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("rewrite did not start copying its AOF tail")
	}

	secondWriteDone := make(chan error, 1)
	go func() {
		aof.RLock()
		defer aof.RUnlock()
		if err := redis.ReplayCommand(manager, "tenant-a", 0, "RPUSH", []string{"events", "during-tail-copy"}); err != nil {
			secondWriteDone <- err
			return
		}
		secondWriteDone <- aof.AppendRedis("tenant-a", 0, "RPUSH", []string{"events", "during-tail-copy"})
	}()
	select {
	case err := <-secondWriteDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("online write blocked while rewrite copied its AOF tail")
	}
	close(resumeTailCopy)
	if err := <-rewriteDone; err != nil {
		t.Fatal(err)
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}

	restored := redis.NewTenantManager()
	defer restored.Close()
	if err := NewRDB(rdbPath, 1, restored).Load(); err != nil {
		t.Fatal(err)
	}
	if err := NewAOF(aofPath, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
	tenant, err := restored.GetTenant("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	tenant.RLock()
	events := tenant.GetDBForPersistence(0).GetListKeys()["events"]
	tenant.RUnlock()
	if events == nil || events.Len() != 3 {
		t.Fatalf("restored events = %#v, want three entries", events)
	}
	if first, _ := events.At(0); first != "before" {
		t.Fatalf("first event = %q", first)
	}
	if second, _ := events.At(1); second != "after" {
		t.Fatalf("second event = %q", second)
	}
	if third, _ := events.At(2); third != "during-tail-copy" {
		t.Fatalf("third event = %q", third)
	}
}

func TestAOFRewriteUsesIsolatedStorageForDiskKVTenant(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	rdbPath := filepath.Join(dir, "dump.rdb")
	manager := redis.NewTenantManagerForPersistence(filepath.Join(dir, "live-disk-kv"))
	defer manager.Close()
	if err := manager.CreateTenantWithStorageMode("disk-tenant", "secret", 1<<20, 1000, 1000, redis.StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	aof := NewAOF(aofPath, AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	aof.Lock()
	err := aof.AppendTenantCreateWithStorageLocked("disk-tenant", "secret", 1<<20, 1000, 1000, redis.StorageModeDiskKV)
	aof.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := redis.ReplayCommand(manager, "disk-tenant", 0, "SET", []string{"session", "persisted"}); err != nil {
		t.Fatal(err)
	}
	if err := aof.AppendRedis("disk-tenant", 0, "SET", []string{"session", "persisted"}); err != nil {
		t.Fatal(err)
	}
	if err := aof.Rewrite(NewRDB(rdbPath, 1, manager)); err != nil {
		t.Fatal(err)
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}

	restored := redis.NewTenantManagerForPersistence(filepath.Join(dir, "restored-disk-kv"))
	defer restored.Close()
	if err := NewRDB(rdbPath, 1, restored).Load(); err != nil {
		t.Fatal(err)
	}
	if err := NewAOF(aofPath, AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
	tenant, err := restored.GetTenant("disk-tenant")
	if err != nil {
		t.Fatal(err)
	}
	if tenant.StorageMode() != redis.StorageModeDiskKV {
		t.Fatalf("storage mode = %q", tenant.StorageMode())
	}
	tenant.RLock()
	got := tenant.GetDBForPersistence(0).GetStringKeys()["session"]
	tenant.RUnlock()
	if got != "persisted" {
		t.Fatalf("restored disk value = %q", got)
	}
}

func TestAOFCloseWaitsForRewrite(t *testing.T) {
	dir := t.TempDir()
	manager := redis.NewTenantManager()
	defer manager.Close()
	aof := NewAOF(filepath.Join(dir, "appendonly.aof"), AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}

	boundaryCaptured := make(chan struct{})
	resumeRewrite := make(chan struct{})
	aof.rewriteBoundaryHook = func() {
		close(boundaryCaptured)
		<-resumeRewrite
	}
	rewriteDone := make(chan error, 1)
	go func() { rewriteDone <- aof.Rewrite(NewRDB(filepath.Join(dir, "dump.rdb"), 1, manager)) }()
	<-boundaryCaptured

	closeDone := make(chan error, 1)
	go func() { closeDone <- aof.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before rewrite completed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(resumeRewrite)
	if err := <-rewriteDone; err != nil {
		t.Fatal(err)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
}

func TestAutoRewriteCooldownUsesPreviousDuration(t *testing.T) {
	manager := redis.NewTenantManager()
	defer manager.Close()
	aof := NewAOF(filepath.Join(t.TempDir(), "appendonly.aof"), AOFSyncEverySec, manager)
	if got := aof.autoRewriteCooldown(); got != minimumAutoRewriteCooldown {
		t.Fatalf("default cooldown = %s", got)
	}
	aof.lastRewriteDuration = 3 * time.Minute
	if got := aof.autoRewriteCooldown(); got != 3*time.Minute {
		t.Fatalf("adaptive cooldown = %s", got)
	}
}
