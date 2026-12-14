package persistence

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

func pairTestPaths(t *testing.T) rewritePaths {
	t.Helper()
	return newRewritePaths(filepath.Join(t.TempDir(), "dump.rdb"), filepath.Join(t.TempDir(), "appendonly.aof"))
}

func pairTestManager(t *testing.T) *redis.TenantManager {
	t.Helper()
	m := redis.NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(m.Close)
	return m
}

func pairTestFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func requirePairOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func recoverPairCounter(t *testing.T, paths rewritePaths, want string) {
	t.Helper()
	m := pairTestManager(t)
	requirePairOK(t, RecoverAOFRewrite(paths.aof, paths.rdb))
	requirePairOK(t, NewRDB(paths.rdb, 1, m).LoadForAOF(paths.aof))
	stat, err := os.Stat(paths.aof)
	requirePairOK(t, err)
	requirePairOK(t, replayAOFPrefix(paths.aof, stat.Size(), m, 0, 0))
	if got := liveStringValue(t, m, "tenant-a", "counter"); got != want {
		t.Fatalf("counter = %q, want %q", got, want)
	}
}

func TestAOFPairRefusesCrossGenerationFallback(t *testing.T) {
	paths := pairTestPaths(t)
	m := pairTestManager(t)
	rdb := NewRDB(paths.rdb, 1, m)
	aof := NewAOF(paths.aof, AOFSyncAlways, m)
	requirePairOK(t, rdb.LoadForAOF(paths.aof))
	requirePairOK(t, aof.Open())
	t.Cleanup(func() { requirePairOK(t, aof.Close()) })
	requirePairOK(t, aof.AppendTenantCreate("tenant-a", "", 1<<20, 100, 100))
	requirePairOK(t, aof.AppendRedis("tenant-a", 0, "SET", []string{"counter", "1"}))
	recoverPairCounter(t, paths, "1") // 无 RDB 的旧独立日志仍可回放。
	requirePairOK(t, aof.Rewrite(rdb))
	requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCRBY", []string{"counter", "10"}))
	oldAOF := pairTestFile(t, paths.aof)
	requirePairOK(t, aof.Rewrite(rdb))
	requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCRBY", []string{"counter", "100"}))
	requirePairOK(t, aof.Close())
	recoverPairCounter(t, paths, "111")
	oldRDB := pairTestFile(t, backupPath(paths.rdb))
	latest := pairTestFile(t, paths.rdb)
	log := pairTestFile(t, paths.aof)
	corrupt := bytes.Clone(latest)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name              string
		snapshot, journal []byte
		withBackup        bool
	}{
		{"bad checksum", corrupt, log, true},
		{"missing primary", nil, log, true},
		{"missing all snapshots", nil, log, false},
		{"missing AOF", latest, nil, true},
		{"truncated AOF", latest, []byte{}, true},
		{"old backup as primary", oldRDB, log, false},
		{"old AOF", latest, oldAOF, false},
		{"header deleted", latest, log[aofBaseBytes:], false},
		{"unbound old pair", oldRDB, oldAOF[aofBaseBytes:], true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pairTestPaths(t)
			if tc.snapshot != nil {
				requirePairOK(t, os.WriteFile(p.rdb, tc.snapshot, 0600))
			}
			if tc.journal != nil {
				requirePairOK(t, os.WriteFile(p.aof, tc.journal, 0600))
			}
			if tc.withBackup {
				requirePairOK(t, os.WriteFile(backupPath(p.rdb), oldRDB, 0600))
			}
			fresh := pairTestManager(t)
			if err := NewRDB(p.rdb, 1, fresh).LoadForAOF(p.aof); err == nil || fresh.GetTenantCount() != 0 {
				t.Fatalf("accepted incomplete history or installed tenants: %v", err)
			}
			if tc.withBackup && !bytes.Equal(tc.snapshot, latest) {
				requirePairOK(t, NewRDB(p.rdb, 1, fresh).Load())
				if got := liveStringValue(t, fresh, "tenant-a", "counter"); got != "1" {
					t.Fatalf("RDB-only backup = %q, want 1", got)
				}
			}
		})
	}
	// 备份单元可迁移至新目录，不依赖源机器的路径或 inode。
	moved := pairTestPaths(t)
	requirePairOK(t, os.WriteFile(moved.rdb, latest, 0600))
	requirePairOK(t, os.WriteFile(moved.aof, log, 0600))
	recoverPairCounter(t, moved, "111")
}

func TestAOFPairRefusesRewriteWithMissingBaseline(t *testing.T) {
	p := pairTestPaths(t)
	m := pairTestManager(t)
	rdb := NewRDB(p.rdb, 1, m)
	aof := NewAOF(p.aof, AOFSyncAlways, m)
	requirePairOK(t, aof.Open())
	t.Cleanup(func() { requirePairOK(t, aof.Close()) })
	requirePairOK(t, aof.AppendTenantCreate("tenant-a", "", 1<<20, 100, 100))
	requirePairOK(t, aof.Rewrite(rdb))
	requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCR", []string{"counter"}))
	success := aof.RewriteStatus()
	original := pairTestFile(t, p.aof)
	requirePairOK(t, os.Rename(p.rdb, backupPath(p.rdb)))
	if err := aof.Rewrite(rdb); err == nil {
		t.Fatal("rewrite used a backup without the primary RDB")
	}
	failure := aof.RewriteStatus()
	if success.Succeeded.IsZero() || failure.Succeeded != success.Succeeded || failure.Failed.Before(failure.Attempted) || failure.Attempted.Before(success.Succeeded) || failure.Failures != 1 || failure.Running || failure.Pending != 0 {
		t.Fatalf("重写失败覆盖了成功状态: %+v", failure)
	}
	assertNoPairFile(t, p.rdb)
	if !bytes.Equal(original, pairTestFile(t, p.aof)) {
		t.Fatal("failed rewrite changed the active AOF")
	}
}

func TestAOFPairChecksContinuousRewriteTail(t *testing.T) {
	p := pairTestPaths(t)
	m := pairTestManager(t)
	aof := NewAOF(p.aof, AOFSyncAlways, m)
	requirePairOK(t, aof.Open())
	requirePairOK(t, aof.AppendTenantCreate("tenant-a", "", 1<<20, 100, 100))
	aof.rewriteBoundaryHook = func() {
		requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCRBY", []string{"counter", "10"}))
	}
	aof.rewriteTailCopyHook = func(_, _ int64) {
		aof.rewriteTailCopyHook = nil
		requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCR", []string{"counter"}))
	}
	requirePairOK(t, aof.Rewrite(NewRDB(p.rdb, 1, m)))
	requirePairOK(t, aof.Close())
	recoverPairCounter(t, p, "11")
	original := pairTestFile(t, p.aof)
	modified := bytes.Replace(original, []byte(`"10"`), []byte(`"20"`), 1)
	if bytes.Equal(original, modified) {
		// 新编码可能以二进制表示参数，改动一个业务字段的单字节同样必须被拒绝。
		modified[aofBaseBytes+1] ^= 1
	}
	for _, broken := range [][]byte{original[:aofBaseBytes], original[:len(original)-1], modified} {
		requirePairOK(t, os.WriteFile(p.aof, broken, 0600))
		if err := NewRDB(p.rdb, 1, pairTestManager(t)).LoadForAOF(p.aof); err == nil {
			t.Fatal("accepted incomplete or corrupt inherited AOF tail")
		}
	}
}

func TestPreparePromotionReplacesOldHistory(t *testing.T) {
	for _, hadOld := range []bool{false, true} {
		p := pairTestPaths(t)
		if hadOld {
			writeTestFile(t, p.rdb, "old snapshot")
			writeTestFile(t, p.aof, `{"type":"redis","instance_id":"tenant-a","command":"INCR","args":["counter"]}`+"\n")
		}
		m := pairTestManager(t)
		requirePairOK(t, m.CreateTenant("tenant-a", "", 1<<20, 100, 100))
		tenant, err := m.GetTenant("tenant-a")
		requirePairOK(t, err)
		setPersistedString(tenant, "counter", "8")
		rdb := NewRDB(p.rdb, 1, m)
		requirePairOK(t, rdb.PreparePromotion(p.aof))
		recoverPairCounter(t, p, "8")
		if len(pairTestFile(t, p.aof)) != aofBaseBytes {
			t.Fatal("promotion must not retain previous AOF commands")
		}
		aof := NewAOF(p.aof, AOFSyncAlways, m)
		requirePairOK(t, aof.Open())
		requirePairOK(t, aof.AppendRedis("tenant-a", 0, "INCR", []string{"counter"}))
		requirePairOK(t, aof.Close())
		recoverPairCounter(t, p, "9")
		// 暂存路径不可用或与数据文件冲突，不得更换活动文件。
		requirePairOK(t, os.Mkdir(p.newAOF, 0700))
		if err := rdb.PreparePromotion(p.aof); err == nil {
			t.Fatal("promotion unexpectedly succeeded with unusable staging path")
		}
		if err := rdb.PreparePromotion(p.rdb); err == nil {
			t.Fatal("promotion accepted overlapping paths")
		}
		requirePairOK(t, os.Remove(p.newAOF))
		recoverPairCounter(t, p, "9")
	}
}

func TestPreparePromotionRejectsMissingDiskString(t *testing.T) {
	p := pairTestPaths(t)
	m := pairTestManager(t)
	requirePairOK(t, m.CreateTenantWithStorageMode("tenant-a", "", 1<<20, 100, 100, redis.StorageModeDiskKV))
	tenant, err := m.GetTenant("tenant-a")
	requirePairOK(t, err)
	// 有效空串不能和缺失磁盘值混为一谈。
	setPersistedString(tenant, "counter", "")
	rdb := NewRDB(p.rdb, 1, m)
	requirePairOK(t, rdb.PreparePromotion(p.aof))
	log, snapshot := pairTestFile(t, p.aof), pairTestFile(t, p.rdb)
	tenant.Lock()
	tenant.GetDBForPersistence(0).SetKeys(map[string]string{"missing": "string"})
	tenant.Unlock()
	if err := rdb.PreparePromotion(p.aof); err == nil {
		t.Fatal("promotion silently replaced a missing disk value with an empty string")
	}
	if !bytes.Equal(log, pairTestFile(t, p.aof)) || !bytes.Equal(snapshot, pairTestFile(t, p.rdb)) {
		t.Fatal("failed promotion changed the previous file pair")
	}
}

func TestAOFPairRetainsHistoricalTTLAtRewriteBoundary(t *testing.T) {
	p := pairTestPaths(t)
	m := pairTestManager(t)
	requirePairOK(t, m.CreateTenant("tenant-a", "", 1<<20, 100, 100))
	tenant, err := m.GetTenant("tenant-a")
	requirePairOK(t, err)
	setPersistedString(tenant, "counter", "8")
	// 模拟前缀截取、尾部 PERSIST、折叠完成之间跨越 TTL，无需等待墙钟。
	expires := time.Now().Add(-time.Hour)
	tenant.Lock()
	ok := tenant.GetDBForPersistence(0).SetTTLForPersistence("counter", expires.UnixNano())
	tenant.Unlock()
	if !ok {
		t.Fatal("test key not found")
	}
	staged := NewRDB(p.newRDB, 1, m)
	staged.snapshotAt = expires.Add(-time.Second).UnixNano()
	base, err := staged.stageAOFBase(p, 0)
	requirePairOK(t, err)
	requirePairOK(t, os.Rename(p.newRDB, p.rdb))
	base.Checksum = hex.EncodeToString(base.checksum().Sum(nil))
	line, err := base.line()
	requirePairOK(t, err)
	requirePairOK(t, os.WriteFile(p.aof, line, 0600))
	fold := NewAOF(p.aof, AOFSyncAlways, m)
	_, err = fold.foldPrefixToRDB(p, aofBaseBytes, expires.Add(-time.Millisecond).UnixNano())
	requirePairOK(t, err)
	decoded, _, err := decodeRDBFile(p.newRDB, pairTestManager(t), true)
	requirePairOK(t, err)
	if got := decoded.tenants[0].GetDBForPersistence(0).GetTTL()["counter"]; !got.Equal(expires) {
		t.Fatalf("lost TTL needed by a later PERSIST: got %v, want %v", got, expires)
	}
	_, err = fold.foldPrefixToRDB(p, aofBaseBytes, expires.UnixNano())
	requirePairOK(t, err)
	decoded, _, err = decodeRDBFile(p.newRDB, pairTestManager(t), true)
	requirePairOK(t, err)
	if _, exists := decoded.tenants[0].GetDBForPersistence(0).GetStringKeys()["counter"]; exists {
		t.Fatal("retained a key already expired at the rewrite boundary")
	}
}

func TestReplayPrefixReadsLongRecordsAndRequiresExactBoundary(t *testing.T) {
	p := pairTestPaths(t)
	// 用合法的 JSON 前导空白模拟超大行，避免构造超大命令对象。
	line := append(bytes.Repeat([]byte{' '}, 32<<20), []byte(`{"type":"tenant_create","instance_id":"tenant-a"}`+"\n")...)
	requirePairOK(t, os.WriteFile(p.aof, line, 0600))
	m := pairTestManager(t)
	requirePairOK(t, replayAOFPrefix(p.aof, int64(len(line)), m, 0, 0))
	if m.GetTenantCount() != 1 {
		t.Fatal("oversize entry was skipped")
	}
	if err := replayAOFPrefix(p.aof, int64(len(line))+1, m, 0, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short prefix not rejected: %v", err)
	}
}
