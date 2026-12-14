package metrics

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// statm 的第二列是当前驻留页数，不能假定所有 Linux 系统都使用 4 KiB 页。
func parseStatmRSS(data string, pageSize uint64) (uint64, bool) {
	fields := strings.Fields(data)
	if len(fields) < 2 || pageSize == 0 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil || pages == 0 || pages > math.MaxUint64/pageSize {
		return 0, false
	}
	return pages * pageSize, true
}

// ContainerMemory 对应本进程所在 memory cgroup。上限为 max 时 known 和
// unlimited 均为 true，limit_bytes 只在 known 且非 unlimited 时有意义。
type ContainerMemory struct {
	UsageBytes     uint64 `json:"container_memory_usage_bytes"`
	UsageKnown     bool   `json:"container_memory_usage_known"`
	LimitBytes     uint64 `json:"container_memory_limit_bytes"`
	LimitKnown     bool   `json:"container_memory_limit_known"`
	LimitUnlimited bool   `json:"container_memory_limit_unlimited"`
}

func readContainerMemory(procSelf string) ContainerMemory {
	memberships, err := os.ReadFile(filepath.Join(procSelf, "cgroup"))
	if err != nil {
		return ContainerMemory{}
	}
	group, v1 := memoryGroup(string(memberships))
	if !filepath.IsAbs(group) || filepath.Clean(group) != group {
		return ContainerMemory{}
	}
	mounts, err := os.ReadFile(filepath.Join(procSelf, "mountinfo"))
	if err != nil {
		return ContainerMemory{}
	}
	for line := range strings.SplitSeq(string(mounts), "\n") {
		dir := memoryMountDir(line, group, v1)
		if dir == "" {
			continue
		}
		if mem := readMemoryGroup(dir, v1); mem.UsageKnown || mem.LimitKnown {
			return mem
		}
	}
	return ContainerMemory{}
}

// 混合层级中，显式绑定到 v1 的 memory 控制器优先于 v2 的统一层级。
func memoryGroup(memberships string) (group string, v1 bool) {
	for line := range strings.SplitSeq(memberships, "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		if slices.Contains(strings.Split(parts[1], ","), "memory") {
			return parts[2], true
		}
		if parts[0] == "0" && parts[1] == "" {
			group = parts[2]
		}
	}
	return group, false
}

var mountEscapes = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

// mountinfo 的第 4、5 列是挂载根和挂载点。容器可能只挂载某棵子树，
// 不得在叶节点读失败后改报宿主机根 cgroup 的指标。
func memoryMountDir(line, group string, v1 bool) string {
	before, after, ok := strings.Cut(line, " - ")
	if !ok || !strings.HasPrefix(after, "cgroup") {
		return ""
	}
	fs := strings.Fields(after)
	if len(fs) < 3 {
		return ""
	}
	if v1 {
		if fs[0] != "cgroup" || !slices.Contains(strings.Split(fs[2], ","), "memory") {
			return ""
		}
	} else if fs[0] != "cgroup2" {
		return ""
	}
	fields := strings.Fields(before)
	if len(fields) < 6 {
		return ""
	}
	root, mount := mountEscapes.Replace(fields[3]), mountEscapes.Replace(fields[4])
	rel, err := filepath.Rel(root, group)
	if err != nil || !filepath.IsLocal(rel) || !filepath.IsAbs(mount) {
		return ""
	}
	return filepath.Join(mount, rel)
}

func readMemoryGroup(dir string, v1 bool) ContainerMemory {
	usageFile, limitFile := "memory.current", "memory.max"
	if v1 {
		usageFile, limitFile = "memory.usage_in_bytes", "memory.limit_in_bytes"
	}
	var mem ContainerMemory
	if data, err := os.ReadFile(filepath.Join(dir, usageFile)); err == nil {
		if bytes, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); err == nil {
			mem.UsageBytes, mem.UsageKnown = bytes, true
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, limitFile))
	if err != nil {
		return mem
	}
	value := strings.TrimSpace(string(data))
	if !v1 && value == "max" {
		mem.LimitKnown, mem.LimitUnlimited = true, true
	} else if limit, err := strconv.ParseUint(value, 10, 64); err == nil {
		// v1 的无限制哨兵是按页向下对齐的 LONG_MAX。
		unlimited := uint64(math.MaxInt64) &^ uint64(os.Getpagesize()-1)
		mem.LimitKnown = true
		if v1 && limit >= unlimited {
			mem.LimitUnlimited = true
		} else {
			mem.LimitBytes = limit
		}
	}
	return mem
}
