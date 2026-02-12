package metrics

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// HostMetrics 主机级指标
type HostMetrics struct {
	// ProcessMemBytes 进程总内存占用（RSS，字节）
	ProcessMemBytes uint64 `json:"process_mem_bytes"`
	// GoHeapBytes Go 堆内存（字节）
	GoHeapBytes uint64 `json:"go_heap_bytes"`
	// DiskFreeBytes 指定路径所在磁盘的剩余空间（字节）
	DiskFreeBytes uint64 `json:"disk_free_bytes"`
	// DiskTotalBytes 指定路径所在磁盘的总空间（字节）
	DiskTotalBytes uint64 `json:"disk_total_bytes"`
	// LoadAvg1 CPU 1 分钟负载（若不可用则为 0）
	LoadAvg1 float64 `json:"load_avg_1"`
	// LoadAvg5 CPU 5 分钟负载
	LoadAvg5 float64 `json:"load_avg_5"`
	// LoadAvg15 CPU 15 分钟负载
	LoadAvg15 float64 `json:"load_avg_15"`
}

// GetHostMetrics 获取主机级指标
func GetHostMetrics(diskPath string) HostMetrics {
	m := HostMetrics{}
	m.ProcessMemBytes, m.GoHeapBytes = getProcessMemory()
	m.DiskFreeBytes, m.DiskTotalBytes = getDiskSpace(diskPath)
	m.LoadAvg1, m.LoadAvg5, m.LoadAvg15 = getLoadAvg()
	return m
}

func getProcessMemory() (rss uint64, heap uint64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heap = ms.Alloc

	// 尝试获取进程 RSS（系统级）
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err == nil {
		// Linux: Maxrss 单位 KB；Darwin: Maxrss 单位 bytes
		rss = uint64(r.Maxrss)
		if runtime.GOOS == "linux" {
			rss *= 1024
		}
	}
	if rss == 0 {
		rss = ms.Sys + ms.HeapInuse // 近似值
	}
	return rss, heap
}

func getDiskSpace(path string) (free uint64, total uint64) {
	if path == "" {
		return 0, 0
	}
	// 获取路径所在目录（若是文件则取其父目录）
	dir := path
	if info, err := os.Stat(path); err == nil && !info.IsDir() {
		dir = filepath.Dir(path)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return 0, 0
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		return 0, 0
	}
	// 块大小 * 块数
	bsize := uint64(stat.Bsize)
	free = bsize * uint64(stat.Bavail)
	total = bsize * uint64(stat.Blocks)
	return free, total
}

func getLoadAvg() (l1, l5, l15 float64) {
	switch runtime.GOOS {
	case "linux":
		return getLoadAvgLinux()
	case "darwin":
		return getLoadAvgDarwin()
	default:
		return 0, 0, 0
	}
}

func getLoadAvgLinux() (l1, l5, l15 float64) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0
	}
	parts := strings.Fields(string(data))
	if len(parts) < 3 {
		return 0, 0, 0
	}
	l1, _ = strconv.ParseFloat(parts[0], 64)
	l5, _ = strconv.ParseFloat(parts[1], 64)
	l15, _ = strconv.ParseFloat(parts[2], 64)
	return l1, l5, l15
}

func execSysctlLoadavg() (string, error) {
	cmd := exec.Command("sysctl", "-n", "vm.loadavg")
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	// Darwin 返回 "{ 1.23 1.45 1.56 }"，去掉大括号
	s := strings.TrimSpace(string(out))
	s = strings.TrimPrefix(s, "{")
	s = strings.TrimSuffix(s, "}")
	return strings.TrimSpace(s), nil
}

func getLoadAvgDarwin() (l1, l5, l15 float64) {
	// Darwin: sysctl vm.loadavg 可能返回 loadavg 结构，用 exec 获取可读格式
	out, err := execSysctlLoadavg()
	if err != nil {
		return 0, 0, 0
	}
	parts := strings.Fields(out)
	if len(parts) < 3 {
		return 0, 0, 0
	}
	l1, _ = strconv.ParseFloat(parts[0], 64)
	l5, _ = strconv.ParseFloat(parts[1], 64)
	l15, _ = strconv.ParseFloat(parts[2], 64)
	return l1, l5, l15
}

// DumpFileSize 获取持久化文件大小（字节）
func DumpFileSize(path string) int64 {
	if path == "" {
		return 0
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}
