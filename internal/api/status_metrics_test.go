package api

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func TestStatusStorageAndMemoryMetrics(t *testing.T) {
	if logger.L == nil {
		logger.Init()
	}
	dir := t.TempDir()
	base := filepath.Join(dir, "kv")
	mgr := redis.NewTenantManagerForPersistence(base)
	t.Cleanup(mgr.Close)
	if err := mgr.CreateTenantWithStorageMode("unused", rand.Text(), 1024, 10, 10, redis.StorageModeDiskKV); err != nil {
		t.Fatal(err)
	}
	tenant, err := mgr.GetTenant("unused")
	if err != nil {
		t.Fatal(err)
	}
	const estimate = 123
	tenant.Lock()
	tenant.SetUsedBytesUnsafe(estimate)
	tenant.Unlock()
	rdb := filepath.Join(dir, "first.rdb")
	s := NewServer("127.0.0.1:0", rand.Text(), mgr, "127.0.0.1:0", rdb)
	t.Cleanup(s.cancel)
	s.SetRDB(persistence.NewRDB(rdb, 1, mgr))
	s.SetStatusAOFPath(filepath.Join(dir, "configured.aof"))

	getStatus := func() StatusResponse {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
		r.Header.Set("Authorization", "Bearer "+s.token)
		w := httptest.NewRecorder()
		s.server.Handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK || bytes.Contains(w.Body.Bytes(), []byte(dir)) {
			t.Fatalf("status failed or exposed storage paths, HTTP %d", w.Code)
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(w.Body.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{
			"process_mem_bytes", "process_rss_bytes", "process_rss_known", "process_peak_rss_bytes", "process_peak_rss_known",
			"go_heap_bytes", "tenant_used_bytes", "tenant_estimated_bytes", "pebble_block_cache_bytes",
			"container_memory_usage_bytes", "container_memory_usage_known", "container_memory_limit_bytes",
			"container_memory_limit_known", "container_memory_limit_unlimited", "disk_known", "disk_total_bytes",
			"disk_free_bytes", "filesystems", "dump_file_bytes", "load_avg_1", "total_qps",
		} {
			if _, ok := raw[key]; !ok {
				t.Errorf("missing %s", key)
			}
		}
		var status StatusResponse
		if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		return status
	}
	st := getStatus()
	if st.DumpFileBytes != 0 || st.TenantEstimatedBytes != estimate || st.TenantUsedBytes != estimate || st.PebbleBlockCacheBytes != 0 {
		t.Fatalf("unexpected storage accounting: %+v", st)
	}
	if st.ProcessMemBytes != st.ProcessRSSBytes || st.GoHeapBytes == 0 || st.DiskTotalBytes != st.Filesystems.RDB.TotalBytes || st.DiskFreeBytes != st.Filesystems.RDB.FreeBytes {
		t.Fatalf("inconsistent aliases: %+v", st)
	}
	if _, err := os.Stat(base); !os.IsNotExist(err) {
		t.Fatalf("status opened unused storage, stat err = %v", err)
	}
	// 按租户查询仍只返回租户指标，不混入进程、主机或其他租户数据。
	r := httptest.NewRequest(http.MethodGet, "/api/v1/status?instance_id=unused", nil)
	r.Header.Set("Authorization", "Bearer "+s.token)
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, r)
	var scoped TenantStatusResponse
	if err := json.Unmarshal(w.Body.Bytes(), &scoped); err != nil || w.Code != http.StatusOK || scoped.UsedBytes != estimate {
		t.Fatalf("invalid tenant status: HTTP %d, err = %v", w.Code, err)
	}
	for _, field := range []string{"filesystems", "process_rss_bytes", "pebble_block_cache_bytes", "tenant_estimated_bytes"} {
		if bytes.Contains(w.Body.Bytes(), []byte(field)) {
			t.Errorf("tenant response contains global field %s", field)
		}
	}
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		return
	}
	if !st.DiskKnown || !st.Filesystems.RDB.FromAncestor || !st.Filesystems.AOF.Known || !st.Filesystems.DiskKV.Known {
		t.Fatalf("missing filesystems before first dump: %+v", st.Filesystems)
	}
	// 已发布的 AOF 路径优先。其父路径异常不应影响另外两个挂载点。
	file := filepath.Join(dir, "not-directory")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s.SetAOF(persistence.NewAOF(filepath.Join(file, "active.aof"), persistence.AOFSyncAlways, mgr))
	st = getStatus()
	if st.Filesystems.AOF.Known || st.Filesystems.AOF.InodesKnown || !st.Filesystems.RDB.Known || !st.Filesystems.DiskKV.Known {
		t.Fatalf("unexpected per-path state: %+v", st.Filesystems)
	}
}
