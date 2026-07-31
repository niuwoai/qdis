package redis

import (
	"bytes"
	"errors"
	"sync"
	"testing"
)

func TestDiskKVStoresStringValueOutsideEntry(t *testing.T) {
	oldBasePath := diskKVBasePath
	ConfigureDiskKVBasePath(t.TempDir())
	t.Cleanup(func() { ConfigureDiskKVBasePath(oldBasePath) })
	tenant := NewTenantStore("disk-tenant", "p", 1<<20, 100, 100)
	if err := tenant.SetStorageMode(StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tenant.diskKV.close() })
	db := tenant.GetDB(0)
	manager := NewTenantManager()
	t.Cleanup(manager.Close)
	server := NewServer(":0", manager)

	if reply, _ := run(server, tenant, db, "SET", "session", "payload"); reply != "OK" {
		t.Fatalf("SET = %q", reply)
	}
	if entry := db.entries["session"]; entry == nil || len(entry.buf) != 0 {
		t.Fatal("disk_kv 的 String value 不应驻留 entry.buf")
	}
	if reply, _ := run(server, tenant, db, "GET", "session"); reply != "payload" {
		t.Fatalf("GET = %q", reply)
	}
	if reply, _ := run(server, tenant, db, "APPEND", "session", "-next"); reply != "12" {
		t.Fatalf("APPEND = %q", reply)
	}
	dump, _ := run(server, tenant, db, "DUMP", "session")
	if dump == "" {
		t.Fatal("DUMP returned empty payload")
	}
	if reply, _ := run(server, tenant, db, "RESTORE", "restored", "0", dump); reply != "OK" {
		t.Fatalf("RESTORE = %q", reply)
	}
	if reply, _ := run(server, tenant, db, "GET", "restored"); reply != "payload-next" {
		t.Fatalf("restored GET = %q", reply)
	}
	if reply, _ := run(server, tenant, db, "RENAME", "session", "renamed"); reply != "OK" {
		t.Fatalf("RENAME = %q", reply)
	}
	if reply, _ := run(server, tenant, db, "GET", "renamed"); reply != "payload-next" {
		t.Fatalf("renamed GET = %q", reply)
	}
	if reply, _ := run(server, tenant, db, "DEL", "renamed"); reply != "1" {
		t.Fatalf("DEL = %q", reply)
	}
	run(server, tenant, db, "DEL", "restored")
}

func TestStorageModeDefaultsAndValidation(t *testing.T) {
	if mode, ok := ParseStorageMode(""); !ok || mode != StorageModeDiskKV {
		t.Fatalf("empty mode = %q, %v", mode, ok)
	}
	if _, ok := ParseStorageMode("unknown"); ok {
		t.Fatal("unknown storage mode should fail")
	}
}

func TestDiskKVConcurrentReads(t *testing.T) {
	store := &tenantDiskKV{path: t.TempDir()}
	want := bytes.Repeat([]byte("v"), 256)
	if err := store.set(0, "hot-key", want); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.close() })

	const readers = 32
	const readsPerReader = 200
	valueMismatch := errors.New("disk KV value mismatch")
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range readsPerReader {
				got, err := store.get(0, "hot-key")
				if err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(got, want) {
					errs <- valueMismatch
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
