package metrics

import (
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestHostMetricsBeforeFirstDump(t *testing.T) {
	dir := t.TempDir()
	paths := StoragePaths{
		RDB:    filepath.Join(dir, "dump.rdb"),
		AOF:    filepath.Join(dir, "log", "appendonly.aof"),
		DiskKV: filepath.Join(dir, "data", "kv"),
	}
	m := GetHostMetricsForStorage(paths)
	if m.GoHeapBytes == 0 || m.ProcessMemBytes != m.ProcessRSSBytes {
		t.Fatalf("invalid heap or RSS alias: %+v", m)
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		if m.ProcessRSSKnown || m.ProcessPeakRSSKnown || m.Filesystems != (Filesystems{}) {
			t.Fatalf("unsupported platform returned known metrics: %+v", m)
		}
		return
	}
	if !m.ProcessRSSKnown || m.ProcessRSSBytes == 0 || !m.ProcessPeakRSSKnown || m.ProcessPeakRSSBytes == 0 {
		t.Fatalf("missing process metrics: %+v", m)
	}
	if runtime.GOOS == "darwin" && m.ContainerMemory != (ContainerMemory{}) {
		t.Fatalf("Darwin should report unknown cgroup metrics: %+v", m.ContainerMemory)
	}
	parent := filesystem(dir)
	for name, fs := range map[string]Filesystem{"rdb": m.Filesystems.RDB, "aof": m.Filesystems.AOF, "disk_kv": m.Filesystems.DiskKV} {
		if !fs.Known || !fs.FromAncestor || fs.TotalBytes == 0 || fs.TotalBytes != parent.TotalBytes || fs.FreeBytes > fs.TotalBytes {
			t.Errorf("%s filesystem = %+v, parent = %+v", name, fs, parent)
		}
		if fs.InodesKnown != parent.InodesKnown || fs.FreeInodes > fs.TotalInodes {
			t.Errorf("%s inodes = %+v, parent = %+v", name, fs, parent)
		}
	}
	if !m.DiskKnown || m.DiskTotalBytes != m.Filesystems.RDB.TotalBytes || m.DiskFreeBytes != m.Filesystems.RDB.FreeBytes {
		t.Errorf("legacy disk fields differ from RDB: %+v", m)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("metrics created files: %v, err = %v", entries, err)
	}
}

func TestFilesystemUnavailableIndependentOfOtherPaths(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "log.aof")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(file, "dump.rdb")
	m := GetHostMetricsForStorage(StoragePaths{RDB: bad, AOF: file})
	if m.DiskKnown || m.DiskFreeBytes != 0 || m.DiskTotalBytes != 0 || m.Filesystems.RDB != (Filesystem{}) || m.Filesystems.DiskKV != (Filesystem{}) {
		t.Fatalf("unknown path has data: %+v", m)
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		if !m.Filesystems.AOF.Known || m.Filesystems.AOF.FromAncestor {
			t.Fatalf("existing file must use its own filesystem: %+v", m.Filesystems.AOF)
		}
		link := filepath.Join(dir, "dangling")
		if err := os.Symlink(filepath.Join(dir, "missing"), link); err != nil {
			t.Fatal(err)
		}
		if fs := filesystem(link); fs != (Filesystem{}) {
			t.Fatalf("dangling link reported parent filesystem: %+v", fs)
		}
	}
}

func TestFilesystemKnownZeroAndUnavailable(t *testing.T) {
	cases := []struct {
		name                      string
		blocks, free, files, left uint64
		want                      Filesystem
	}{
		{"available", 2, 1, 12, 4, Filesystem{Known: true, TotalBytes: 8192, FreeBytes: 4096, InodesKnown: true, TotalInodes: 12, FreeInodes: 4}},
		{"full", 2, 0, 12, 0, Filesystem{Known: true, TotalBytes: 8192, InodesKnown: true, TotalInodes: 12}},
		{"no inodes", 2, 1, 0, 0, Filesystem{Known: true, TotalBytes: 8192, FreeBytes: 4096}},
		{"overflow", math.MaxUint64, 1, 12, 4, Filesystem{InodesKnown: true, TotalInodes: 12, FreeInodes: 4}},
		{"invalid", 1, math.MaxUint64, math.MaxUint64, 0, Filesystem{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := filesystemStats(4096, tc.blocks, tc.free, tc.files, tc.left); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestParseLoad(t *testing.T) {
	for _, tc := range []struct {
		raw string
		one float64
		ok  bool
	}{
		{"0 0 0", 0, true}, {"1.5 2 3 1/12 98", 1.5, true},
		{"", 0, false}, {"1 bad 3", 0, false}, {"NaN 1 0", 0, false}, {"1 -1 0", 0, false},
	} {
		if got, _, _, ok := parseLoad(tc.raw); ok != tc.ok || got != tc.one {
			t.Errorf("parseLoad(%q): got %v, %v", tc.raw, got, ok)
		}
	}
}
