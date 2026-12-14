package metrics

import (
	"context"
	"math"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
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
	m.LoadAvg1, m.LoadAvg5, m.LoadAvg15, _ = getLoadAvg(context.Background())
	return m
}

// HostSample 区分真实的零和无法测量，不使用估算值冒充 RSS。
type HostSample struct {
	Heap, PeakRSS, Free, Total *int64
	Load                       *float64
}

func SampleHost(ctx context.Context, dir string) HostSample {
	var s HostSample
	values := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(values)
	if values[0].Value.Kind() == metrics.KindUint64 {
		if raw := values[0].Value.Uint64(); raw <= math.MaxInt64 {
			heap := int64(raw)
			s.Heap = &heap
		}
	}
	if peak, ok := peakRSS(); ok && peak > 0 && peak <= math.MaxInt64 {
		p := int64(peak)
		s.PeakRSS = &p
	}
	s.Free, s.Total = SampleDisk(dir)
	if one, _, _, ok := getLoadAvg(ctx); ok {
		s.Load = &one
	}
	return s
}

func SampleDisk(dir string) (free, total *int64) {
	fs := filesystem(dir)
	if !fs.Known || fs.TotalBytes == 0 || fs.TotalBytes > math.MaxInt64 || fs.FreeBytes > fs.TotalBytes {
		return nil, nil
	}
	f, t := int64(fs.FreeBytes), int64(fs.TotalBytes)
	return &f, &t
}

func getLoadAvg(ctx context.Context) (l1, l5, l15 float64, ok bool) {
	switch runtime.GOOS {
	case "linux":
		if data, err := os.ReadFile("/proc/loadavg"); err == nil {
			return parseLoad(string(data))
		}
	case "darwin":
		if data, err := execSysctlLoadavg(ctx); err == nil {
			return parseLoad(data)
		}
	}
	return 0, 0, 0, false
}

func execSysctlLoadavg(ctx context.Context) (string, error) {
	cmd := exec.CommandContext(ctx, "sysctl", "-n", "vm.loadavg")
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

func parseLoad(data string) (l1, l5, l15 float64, ok bool) {
	var loads [3]float64
	parts := strings.Fields(data)
	if len(parts) < len(loads) {
		return 0, 0, 0, false
	}
	for i := range loads {
		n, err := strconv.ParseFloat(parts[i], 64)
		if err != nil || n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, 0, 0, false
		}
		loads[i] = n
	}
	return loads[0], loads[1], loads[2], true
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
