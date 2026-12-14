package redis

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestPebbleBlockCacheBytesReadOnly(t *testing.T) {
	base := filepath.Join(t.TempDir(), "kv")
	mgr := NewTenantManagerForPersistence(base)
	t.Cleanup(mgr.Close)
	if got := mgr.DiskKVBasePath(); got != base {
		t.Fatalf("unexpected manager path %q", got)
	}
	var stores []*tenantDiskKV
	for _, id := range []string{"one", "two"} {
		if err := mgr.CreateTenantWithStorageMode(id, rand.Text(), 1024, 10, 10, StorageModeDiskKV); err != nil {
			t.Fatal(err)
		}
		tenant, err := mgr.GetTenant(id)
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, tenant.diskKV)
	}
	if got := mgr.PebbleBlockCacheBytes(); got != 0 {
		t.Fatalf("unopened stores have cache size %d", got)
	}
	if _, err := os.Stat(base); !os.IsNotExist(err) {
		t.Fatalf("metrics created lazy directories, stat err = %v", err)
	}
	var want int64
	for _, store := range stores {
		if err := store.set(0, "key", []byte("value")); err != nil {
			t.Fatal(err)
		}
		db := store.db.Load()
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := store.get(0, "key"); err != nil {
			t.Fatal(err)
		}
		cached := db.Metrics().BlockCache.Size
		if cached <= 0 {
			t.Fatal("fixture failed to populate the block cache")
		}
		want += cached
	}
	if got := mgr.PebbleBlockCacheBytes(); got != want {
		t.Fatalf("cache bytes = %d, want %d", got, want)
	}
	for _, store := range stores {
		if err := store.close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := mgr.PebbleBlockCacheBytes(); got != 0 {
		t.Fatalf("closed stores have cache size %d", got)
	}
	for _, store := range stores {
		if store.db.Load() != nil || store.failure.Load() != nil {
			t.Fatal("sampling reopened or marked a closed database failed")
		}
	}
}
