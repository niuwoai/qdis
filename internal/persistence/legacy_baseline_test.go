package persistence

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

func TestBindLegacyBaseline(t *testing.T) {
	const value = "\x00\xff\x80A"
	p := pairTestPaths(t)
	source := pairTestManager(t)
	modes := map[string]redis.StorageMode{"disk": redis.StorageModeDiskKV, "memory": redis.StorageModeMemory}
	expires := time.Now().Add(time.Hour).UnixNano()
	for id, mode := range modes {
		requirePairOK(t, source.CreateTenantWithStorageMode(id, "", 1<<20, 100, 100, mode))
		tenant, err := source.GetTenant(id)
		requirePairOK(t, err)
		tenant.SetEvictionPolicy(redis.EvictAllKeysLRU)
		setPersistedString(tenant, "k", value)
		tenant.Lock()
		ok := tenant.GetDBForPersistence(0).SetTTLForPersistence("k", expires)
		tenant.Unlock()
		if !ok {
			t.Fatal("missing test key")
		}
	}
	requirePairOK(t, NewRDB(p.rdb, 1, source).Dump())
	requirePairOK(t, os.WriteFile(p.aof, nil, 0600))
	original := pairTestFile(t, p.rdb)
	out := filepath.Join(t.TempDir(), "converted")
	requirePairOK(t, BindLegacyBaseline(p.rdb, p.aof, out))
	if !bytes.Equal(original, pairTestFile(t, p.rdb)) || len(pairTestFile(t, p.aof)) != 0 {
		t.Fatal("legacy inputs modified")
	}
	bound := newRewritePaths(filepath.Join(out, "dump.rdb"), filepath.Join(out, "appendonly.aof"))
	restored := pairTestManager(t)
	requirePairOK(t, NewRDB(bound.rdb, 1, restored).LoadForAOF(bound.aof))
	requirePairOK(t, NewAOF(bound.aof, AOFSyncAlways, restored).Replay())
	for id, mode := range modes {
		tenant, err := restored.GetTenant(id)
		requirePairOK(t, err)
		if tenant.StorageMode() != mode || tenant.EvictionPolicy() != redis.EvictAllKeysLRU || liveStringValue(t, restored, id, "k") != value || tenant.GetDB(0).GetTTL()["k"].UnixNano() != expires {
			t.Fatalf("lost storage mode, policy, TTL or binary content for %s", id)
		}
	}
	if err := BindLegacyBaseline(p.rdb, p.aof, out); err == nil {
		t.Fatal("output reused")
	}
	corrupt := bytes.Clone(original)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name          string
		snapshot, log []byte
		interrupted   bool
	}{
		{"nonempty", original, []byte("\n"), false},
		{"bound", pairTestFile(t, bound.rdb), nil, false},
		{"bad CRC", corrupt, nil, false},
		{"legacy JSON", []byte(`{"version":3}`), nil, false},
		{"unfinished rewrite", original, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := pairTestPaths(t)
			requirePairOK(t, os.WriteFile(files.rdb, tc.snapshot, 0600))
			requirePairOK(t, os.WriteFile(files.aof, tc.log, 0600))
			if tc.interrupted {
				requirePairOK(t, os.WriteFile(files.manifest, nil, 0600))
			}
			if err := BindLegacyBaseline(files.rdb, files.aof, filepath.Join(t.TempDir(), "new")); err == nil {
				t.Fatal("accepted unsafe input")
			}
			if !bytes.Equal(tc.snapshot, pairTestFile(t, files.rdb)) || !bytes.Equal(tc.log, pairTestFile(t, files.aof)) {
				t.Fatal("changed failed input")
			}
		})
	}
}

func TestCorruptDiskSnapshotReleasesHandlesBeforeFallback(t *testing.T) {
	m := pairTestManager(t)
	requirePairOK(t, m.CreateTenantWithStorageMode("disk", "", 1<<20, 100, 100, redis.StorageModeDiskKV))
	requirePairOK(t, redis.ReplayCommand(m, "disk", 0, "SET", []string{"key", "value"}))
	requirePairOK(t, redis.ReplayCommand(m, "disk", 1, "SET", []string{"key", "second"}))
	p := pairTestPaths(t)
	requirePairOK(t, NewRDB(p.rdb, 1, m).Dump())
	snapshot := pairTestFile(t, p.rdb)
	badCRC := bytes.Clone(snapshot)
	badCRC[len(badCRC)-1] ^= 1
	for name, damaged := range map[string][]byte{"crc": badCRC, "inside tenant": snapshot[:len(snapshot)-rdbChecksumBytes-3]} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "dump.rdb")
			requirePairOK(t, os.WriteFile(path, damaged, 0600))
			requirePairOK(t, os.WriteFile(backupPath(path), snapshot, 0600))
			target := pairTestManager(t)
			requirePairOK(t, NewRDB(path, 1, target).Load())
			if liveStringValue(t, target, "disk", "key") != "value" {
				t.Fatal("disk fallback lost the backup")
			}
		})
	}
}
