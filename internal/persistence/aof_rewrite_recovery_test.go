package persistence

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRecoverAOFRewriteRollsBackPreparedPair(t *testing.T) {
	paths := newRewritePaths(filepath.Join(t.TempDir(), "dump.rdb"), filepath.Join(t.TempDir(), "appendonly.aof"))
	writeTestFile(t, paths.oldRDB, "old-rdb")
	writeTestFile(t, paths.oldAOF, "old-aof")
	writeTestFile(t, paths.rdb, "new-rdb")
	writeTestFile(t, paths.aof, "new-aof")
	manifest := rewriteManifest{Version: rewriteManifestVersion, Phase: "prepared", HadRDB: true, RDBPath: paths.rdb, AOFPath: paths.aof}
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		t.Fatal(err)
	}

	if err := RecoverAOFRewrite(paths.aof, paths.rdb); err != nil {
		t.Fatal(err)
	}
	assertTestFile(t, paths.rdb, "old-rdb")
	assertTestFile(t, paths.aof, "old-aof")
	if _, err := os.Stat(paths.manifest); !os.IsNotExist(err) {
		t.Fatalf("manifest still exists: %v", err)
	}
}

func TestRecoverAOFRewriteFinishesCommittedPair(t *testing.T) {
	paths := newRewritePaths(filepath.Join(t.TempDir(), "dump.rdb"), filepath.Join(t.TempDir(), "appendonly.aof"))
	writeTestFile(t, paths.oldRDB, "old-rdb")
	writeTestFile(t, paths.oldAOF, "old-aof")
	writeTestFile(t, paths.rdb, "new-rdb")
	writeTestFile(t, paths.aof, "new-aof")
	manifest := rewriteManifest{Version: rewriteManifestVersion, Phase: "committed", HadRDB: true, RDBPath: paths.rdb, AOFPath: paths.aof}
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		t.Fatal(err)
	}

	if err := RecoverAOFRewrite(paths.aof, paths.rdb); err != nil {
		t.Fatal(err)
	}
	assertTestFile(t, paths.rdb, "new-rdb")
	assertTestFile(t, paths.aof, "new-aof")
	assertTestFile(t, backupPath(paths.rdb), "old-rdb")
	if _, err := os.Stat(paths.oldAOF); !os.IsNotExist(err) {
		t.Fatalf("old AOF still exists: %v", err)
	}
}

func writeTestFile(t *testing.T, path, value string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(value), 0644); err != nil {
		t.Fatal(err)
	}
}

func assertTestFile(t *testing.T, path, want string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != want {
		t.Fatalf("%s = %q, want %q", path, raw, want)
	}
}
