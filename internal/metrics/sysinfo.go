package metrics

import (
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

// HostMetrics 保留旧字段。process_mem_bytes 与当前 RSS 同源，disk_* 对应 RDB。
// 采集失败时数值为零，对应的 known 为 false，不能按真实的零解释。
type HostMetrics struct {
	ProcessMemBytes     uint64 `json:"process_mem_bytes"`
	ProcessRSSBytes     uint64 `json:"process_rss_bytes"`
	ProcessRSSKnown     bool   `json:"process_rss_known"`
	ProcessPeakRSSBytes uint64 `json:"process_peak_rss_bytes"`
	ProcessPeakRSSKnown bool   `json:"process_peak_rss_known"`
	GoHeapBytes         uint64 `json:"go_heap_bytes"` // runtime.MemStats.HeapAlloc
	ContainerMemory
	DiskFreeBytes  uint64      `json:"disk_free_bytes"`
	DiskTotalBytes uint64      `json:"disk_total_bytes"`
	DiskKnown      bool        `json:"disk_known"`
	Filesystems    Filesystems `json:"filesystems"`
	LoadAvg1       float64     `json:"load_avg_1"`
	LoadAvg5       float64     `json:"load_avg_5"`
	LoadAvg15      float64     `json:"load_avg_15"`
}

// GetHostMetrics 兼容仅提供 RDB 路径的调用方。
func GetHostMetrics(diskPath string) HostMetrics {
	return GetHostMetricsForStorage(StoragePaths{RDB: diskPath})
}

// GetHostMetricsForStorage 分别采集各存储路径，单项不可用不影响其余指标。
func GetHostMetricsForStorage(paths StoragePaths) HostMetrics {
	var m HostMetrics
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m.GoHeapBytes = ms.HeapAlloc
	m.ProcessRSSBytes, m.ProcessRSSKnown = currentRSS()
	m.ProcessMemBytes = m.ProcessRSSBytes
	m.ProcessPeakRSSBytes, m.ProcessPeakRSSKnown = peakRSS()
	if runtime.GOOS == "linux" {
		m.ContainerMemory = readContainerMemory("/proc/self")
	}
	m.Filesystems.RDB = filesystem(paths.RDB)
	m.Filesystems.AOF = filesystem(paths.AOF)
	m.Filesystems.DiskKV = filesystem(paths.DiskKV)
	m.DiskFreeBytes = m.Filesystems.RDB.FreeBytes
	m.DiskTotalBytes = m.Filesystems.RDB.TotalBytes
	m.DiskKnown = m.Filesystems.RDB.Known
	m.LoadAvg1, m.LoadAvg5, m.LoadAvg15 = getLoadAvg()
	return m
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
