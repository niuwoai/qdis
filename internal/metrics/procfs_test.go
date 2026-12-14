package metrics

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStatmCurrentRSS(t *testing.T) {
	for _, tc := range []struct {
		data string
		want uint64
	}{
		{"600 17 2 0 0 0 0\n", 17 * 16384},
		{"600", 0},
		{"600 -1", 0},
		{"600 18446744073709551615", 0},
	} {
		if got, ok := parseStatmRSS(tc.data, 16384); got != tc.want || ok != (tc.want > 0) {
			t.Fatalf("RSS(%q) = %d, %v, want %d", tc.data, got, ok, tc.want)
		}
	}
}

func TestContainerMemoryCgroup(t *testing.T) {
	cases := []struct {
		name, membership, root, mountType, leaf string
		files                                   map[string]string
		want                                    ContainerMemory
	}{
		{
			"v2 subtree", "0::/parent/worker", "/parent", "cgroup2 cgroup rw", "worker",
			map[string]string{"memory.current": "53248\n", "memory.max": "1048576\n"},
			ContainerMemory{UsageBytes: 53248, UsageKnown: true, LimitBytes: 1048576, LimitKnown: true},
		},
		{
			"v2 namespace unlimited", "0::/", "/", "cgroup2 none rw", ".",
			map[string]string{"memory.current": "0", "memory.max": "max\n"},
			ContainerMemory{UsageKnown: true, LimitKnown: true, LimitUnlimited: true},
		},
		{
			"v1 hybrid", "0::/other\n4:cpu,memory:/parent/service", "/", "cgroup cgroup rw,cpu,memory", "parent/service",
			map[string]string{"memory.usage_in_bytes": "82", "memory.limit_in_bytes": "4096"},
			ContainerMemory{UsageBytes: 82, UsageKnown: true, LimitBytes: 4096, LimitKnown: true},
		},
		{
			"v1 unlimited", "7:memory:/worker", "/worker", "cgroup none rw,memory", ".",
			map[string]string{"memory.limit_in_bytes": "9223372036854771712"},
			ContainerMemory{LimitKnown: true, LimitUnlimited: true},
		},
		{
			"invalid limit", "0::/", "/", "cgroup2 none rw", ".",
			map[string]string{"memory.current": "12", "memory.max": "broken"},
			ContainerMemory{UsageBytes: 12, UsageKnown: true},
		},
		{
			"invalid usage with zero limit", "0::/", "/", "cgroup2 none rw", ".",
			map[string]string{"memory.current": "-1", "memory.max": "0"},
			ContainerMemory{LimitKnown: true},
		},
		{
			"missing leaf never uses host", "0::/service", "/", "cgroup2 none rw", ".",
			map[string]string{"memory.current": "42"}, ContainerMemory{},
		},
		{
			"wrong subtree", "0::/sibling", "/other", "cgroup2 none rw", ".",
			map[string]string{"memory.current": "42"}, ContainerMemory{},
		},
		{
			"unknown controller", "2:cpu:/", "/", "cgroup none rw,cpu", ".",
			map[string]string{"memory.usage_in_bytes": "42"}, ContainerMemory{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc := t.TempDir()
			mount := filepath.Join(proc, "cgroup mount")
			leaf := filepath.Join(mount, tc.leaf)
			if err := os.MkdirAll(leaf, 0o700); err != nil {
				t.Fatal(err)
			}
			write := func(path, data string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			write(filepath.Join(proc, "cgroup"), tc.membership+"\n")
			escaped := strings.ReplaceAll(mount, " ", `\040`)
			write(filepath.Join(proc, "mountinfo"), "10 9 0:5 "+tc.root+" "+escaped+" rw shared:1 - "+tc.mountType+"\n")
			for name, value := range tc.files {
				write(filepath.Join(leaf, name), value)
			}
			if got := readContainerMemory(proc); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
