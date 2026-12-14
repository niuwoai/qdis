package adminplane

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/diagnostics"
	"qlite-redis/internal/metrics"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

// Local 只包含本机运行指标的来源，不引用 HTTP 控制凭据、原始日志或数据查询接口。
type Local struct {
	Manager  *redis.TenantManager
	Log      func() *persistence.AOF
	Replica  *repl.Replica
	DumpPath string
	AOFPath  string
	Upstream string
}

func (l Local) sample(ctx context.Context) (diagnostics.Sample, error) {
	if err := ctx.Err(); err != nil {
		return diagnostics.Sample{}, err
	}
	s := diagnostics.Sample{At: time.Now().UTC(), Version: config.Version, Role: "master"}
	if redis.ReplicaMode.Load() {
		s.Role = "replica"
		if l.Replica != nil {
			st := l.Replica.Snapshot()
			s.Linked, s.Bootstraps = &st.Linked, &st.Bootstraps
			s.Upstream = l.Upstream
			if st.Bootstraps > 0 {
				s.Epoch, s.Offset = &st.Epoch, &st.Offset
			}
			if !st.Linked || st.Bootstraps == 0 {
				ready := false
				s.Ready = &ready
			}
		}
	} else if log := l.Log(); log != nil {
		s.AOFEnabled = true
		if info, ok := log.SampleLog(); ok {
			s.Fsync, s.RewriteRunning, s.AOFBytes = info.Fsync, &info.RewriteRunning, &info.Bytes
			s.Epoch, s.Offset = &info.Epoch, &info.Written
			if info.Fault {
				ready := false
				s.AOFError, s.Ready = &info.Fault, &ready
			}
		}
	}
	// 旧基线的 health 不是就绪检查，不把未发现故障表述为健康。
	if f, err := os.Stat(l.DumpPath); err == nil && f.Mode().IsRegular() {
		size := f.Size()
		s.DumpBytes = &size
	}
	s.TenantBytes, s.QPS, s.Evicted = l.Manager.SampleTenants(ctx)
	host := metrics.SampleHost(ctx, filepath.Dir(l.DumpPath))
	s.HeapBytes, s.PeakRSSBytes, s.Load1 = host.Heap, host.PeakRSS, host.Load
	s.DiskFreeBytes, s.DiskTotalBytes = host.Free, host.Total
	if s.AOFEnabled && l.AOFPath != "" {
		s.AOFFreeBytes, s.AOFTotalBytes = metrics.SampleDisk(filepath.Dir(l.AOFPath))
	}
	return s, ctx.Err()
}
