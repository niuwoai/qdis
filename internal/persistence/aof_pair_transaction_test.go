package persistence

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
)

// 覆盖双文件事务中每个更名之后崩溃，包括首次提升尚无旧日志的情况。
func TestAOFPairPreparedCrashPoints(t *testing.T) {
	for _, hadRDB := range []bool{false, true} {
		for _, hadAOF := range []bool{false, true} {
			steps := 2
			if hadRDB {
				steps++
			}
			if hadAOF {
				steps++
			}
			for stop := 0; stop <= steps; stop++ {
				t.Run(fmt.Sprintf("rdb=%t_aof=%t_step=%d", hadRDB, hadAOF, stop), func(t *testing.T) {
					p := pairTestPaths(t)
					writeTestFile(t, p.newRDB, "next snapshot")
					writeTestFile(t, p.newAOF, "next journal")
					m := rewriteManifest{Version: boundRewriteManifestVersion, Phase: "prepared", Generation: "next",
						HadRDB: hadRDB, HadAOF: hadAOF, RDBPath: p.rdb, AOFPath: p.aof}
					var renames [][2]string
					if hadRDB {
						writeTestFile(t, p.rdb, "old snapshot")
						renames = append(renames, [2]string{p.rdb, p.oldRDB})
					}
					renames = append(renames, [2]string{p.newRDB, p.rdb})
					if hadAOF {
						writeTestFile(t, p.aof, "old journal")
						renames = append(renames, [2]string{p.aof, p.oldAOF})
					}
					renames = append(renames, [2]string{p.newAOF, p.aof})
					requirePairOK(t, writeRewriteManifest(p.manifest, m))
					for _, step := range renames[:stop] {
						requirePairOK(t, os.Rename(step[0], step[1]))
					}
					requirePairOK(t, RecoverAOFRewrite(p.aof, p.rdb))
					requirePairOK(t, RecoverAOFRewrite(p.aof, p.rdb))
					if hadRDB {
						assertTestFile(t, p.rdb, "old snapshot")
					} else {
						assertNoPairFile(t, p.rdb)
					}
					if hadAOF {
						assertTestFile(t, p.aof, "old journal")
					} else {
						assertNoPairFile(t, p.aof)
					}
					for _, path := range []string{p.oldAOF, p.oldRDB, p.newAOF, p.newRDB, p.manifest} {
						assertNoPairFile(t, path)
					}
				})
			}
		}
	}
}

func assertNoPairFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be absent, stat error = %v", path, err)
	}
}

func TestAOFPairCommittedRecoveryVerifiesBeforeCleanup(t *testing.T) {
	p := pairTestPaths(t)
	m := pairTestManager(t)
	requirePairOK(t, m.CreateTenant("tenant-a", "", 1<<20, 100, 100))
	tenant, err := m.GetTenant("tenant-a")
	requirePairOK(t, err)
	setPersistedString(tenant, "counter", "7")
	requirePairOK(t, NewRDB(p.rdb, 1, m).PreparePromotion(p.aof))
	var base aofBase
	requirePairOK(t, json.Unmarshal(pairTestFile(t, p.aof), &base))
	writeTestFile(t, p.oldRDB, "old snapshot")
	writeTestFile(t, p.oldAOF, "old journal")
	manifest := rewriteManifest{Version: boundRewriteManifestVersion, Phase: "committed", Generation: "other",
		HadRDB: true, HadAOF: true, RDBPath: p.rdb, AOFPath: p.aof}
	requirePairOK(t, writeRewriteManifest(p.manifest, manifest))
	if err := RecoverAOFRewrite(p.aof, p.rdb); err == nil {
		t.Fatal("accepted a committed generation not matching the files")
	}
	manifest.Generation = base.Generation
	requirePairOK(t, writeRewriteManifest(p.manifest, manifest))
	requirePairOK(t, os.Rename(p.rdb, p.newRDB))
	if err := RecoverAOFRewrite(p.aof, p.rdb); err == nil {
		t.Fatal("accepted missing committed RDB")
	}
	assertTestFile(t, p.oldRDB, "old snapshot")
	assertTestFile(t, p.oldAOF, "old journal")
	requirePairOK(t, os.Rename(p.newRDB, p.rdb))
	recoverPairCounter(t, p, "7")
	assertTestFile(t, backupPath(p.rdb), "old snapshot")
	assertNoPairFile(t, p.oldAOF)
	assertNoPairFile(t, p.manifest)
}

func TestAOFPairMissingOldJournalDoesNotRollBackToNewTail(t *testing.T) {
	p := pairTestPaths(t)
	writeTestFile(t, p.oldRDB, "old snapshot")
	writeTestFile(t, p.rdb, "new snapshot")
	writeTestFile(t, p.aof, "new journal")
	manifest := rewriteManifest{Version: boundRewriteManifestVersion, Phase: "prepared", Generation: "next",
		HadRDB: true, HadAOF: true, RDBPath: p.rdb, AOFPath: p.aof}
	requirePairOK(t, writeRewriteManifest(p.manifest, manifest))
	if err := RecoverAOFRewrite(p.aof, p.rdb); err == nil {
		t.Fatal("accepted missing old AOF")
	}
	assertTestFile(t, p.oldRDB, "old snapshot")
	assertTestFile(t, p.aof, "new journal")
	if err := NewRDB(p.rdb, 1, pairTestManager(t)).PreparePromotion(p.aof); err == nil {
		t.Fatal("promotion overwrote an unresolved transaction")
	}
}
