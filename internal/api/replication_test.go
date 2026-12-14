package api

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
	"qlite-redis/internal/repl"
)

func replicationServer(t *testing.T, master bool) *Server {
	t.Helper()
	if logger.L == nil {
		logger.Init()
	}
	wasReplica := redis.ReplicaMode.Swap(!master)
	t.Cleanup(func() { redis.ReplicaMode.Store(wasReplica) })
	dir := t.TempDir()
	mgr := redis.NewTenantManagerForPersistence(dir)
	t.Cleanup(mgr.Close)
	path := filepath.Join(dir, "dump.rdb")
	s := NewServer("127.0.0.1:0", rand.Text(), mgr, "127.0.0.1:16379", path)
	s.SetRDB(persistence.NewRDB(path, 1, mgr))
	if master {
		aof := persistence.NewAOF(filepath.Join(dir, "log.aof"), persistence.AOFSyncAlways, mgr)
		if err := aof.Open(); err != nil {
			t.Fatal(err)
		}
		s.SetAOF(aof)
		t.Cleanup(func() {
			if err := aof.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	return s
}

func replicationRequest(s *Server, method, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	if path != "/api/v1/live" && path != "/api/v1/health" {
		r.Header.Set("Authorization", "Bearer "+s.token)
	}
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, r)
	return w
}

func TestReplicaReadinessAndPromotionGate(t *testing.T) {
	s := replicationServer(t, false)
	st := repl.Status{}
	s.SetReplicaStatus(func() repl.Status { return st })
	started, proceed := make(chan struct{}), make(chan struct{})
	s.SetPromote(func() error {
		close(started)
		<-proceed
		redis.ReplicaMode.Store(false)
		return nil
	})
	const promote = "/api/v1/replication/promote"
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/api/v1/live", http.StatusOK},
		{http.MethodGet, "/api/v1/health", http.StatusServiceUnavailable},
		{http.MethodPost, promote, http.StatusConflict},
		{http.MethodPost, "/api/v1/tenants", http.StatusForbidden},
		{http.MethodPatch, "/api/v1/tenants/t", http.StatusForbidden},
		{http.MethodDelete, "/api/v1/tenants/t", http.StatusForbidden},
	} {
		if got := replicationRequest(s, tc.method, tc.path).Code; got != tc.want {
			t.Fatalf("%s %s 状态码 %d，期望 %d", tc.method, tc.path, got, tc.want)
		}
	}
	st.Linked = true
	if got := replicationRequest(s, http.MethodGet, "/api/v1/health").Code; got != http.StatusServiceUnavailable {
		t.Fatalf("仅连上流、未追平就绪状态码 %d", got)
	}
	st.Synchronized = true
	if got := replicationRequest(s, http.MethodGet, "/api/v1/health").Code; got != http.StatusOK {
		t.Fatalf("已追平的从库应就绪，实际 %d", got)
	}
	st.Linked = false
	if got := replicationRequest(s, http.MethodGet, "/api/v1/health").Code; got != http.StatusServiceUnavailable {
		t.Fatalf("断线后就绪状态码 %d", got)
	}
	result := make(chan int, 1)
	go func() { result <- replicationRequest(s, http.MethodPost, promote).Code }()
	select {
	case <-started:
	case got := <-result:
		t.Fatalf("有基线的故障接管被拒绝 %d", got)
	case <-time.After(3 * time.Second):
		t.Fatal("升主请求超时")
	}
	second := replicationRequest(s, http.MethodPost, promote).Code
	readOnly := redis.ReplicaMode.Load()
	close(proceed)
	if got := <-result; got != http.StatusOK || second != http.StatusConflict || !readOnly {
		t.Fatalf("升主期间状态错误，第一次 %d，第二次 %d，只读 %v", got, second, readOnly)
	}
}

func TestTenantWritesUseLoggerPublishedAfterStartup(t *testing.T) {
	s := replicationServer(t, false)
	aof := persistence.NewAOF(filepath.Join(t.TempDir(), "promoted.aof"), persistence.AOFSyncAlways, s.manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	s.SetAOF(aof)
	redis.ReplicaMode.Store(false)
	body := fmt.Sprintf(`{"instance_id":"new-tenant","password":%q,"storage_mode":"memory"}`, rand.Text())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenants", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+s.token)
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, req)
	if _, end := aof.Position(); w.Code != http.StatusOK || end == 0 {
		t.Fatalf("升主后的租户写未进入新日志，状态码 %d，位点 %d", w.Code, end)
	}
}

func awaitReplica(t *testing.T, r *repl.Replica, epoch, offset int64) repl.Status {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		st := r.Snapshot()
		if st.Synchronized && st.Linked && (offset < 0 || st.Offset == offset) && (epoch < 0 || st.Epoch == epoch) {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("副本未收敛，期望 (%d,%d)，实际 %+v", epoch, offset, r.Snapshot())
	return repl.Status{}
}

func TestTwoReplicasShareSnapshotAcrossWritesAndRewrite(t *testing.T) {
	s := replicationServer(t, true)
	aof := s.AOF()
	if err := aof.AppendTenantCreate("t", rand.Text(), 1<<28, 100000, 100000); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.server.Handler)
	defer ts.Close()
	start := func() (*repl.Replica, *redis.TenantManager) {
		dir := t.TempDir()
		m := redis.NewTenantManagerForPersistence(dir)
		t.Cleanup(m.Close)
		path := filepath.Join(dir, "replica.rdb")
		r := repl.Start(ts.URL, s.token, m, persistence.NewRDB(path, 0, m), path)
		return r, m
	}
	first, one := start()
	defer first.Stop()
	initial := awaitReplica(t, first, -1, -1)
	if _, end := aof.Position(); initial.Offset != end || end == 0 {
		t.Fatalf("初始位点未覆盖基线元数据，位置 %d，期望 %d", initial.Offset, end)
	}
	if initial.MasterPort != 16379 {
		t.Fatalf("主库 Redis 端口错误 %d", initial.MasterPort)
	}
	appendIncrements := func(n int) {
		for range n {
			if err := aof.AppendRedis("t", 0, "INCR", []string{"n"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	appendIncrements(2)
	second, two := start()
	defer second.Stop()
	_, end := aof.Position()
	awaitReplica(t, second, initial.Epoch, end)
	// 空闲期间反复请求引导都应复用同一代，第一台不必断线。
	for range 3 {
		if got := replicationRequest(s, http.MethodPost, "/api/v1/replication/bootstrap").Code; got != http.StatusOK {
			t.Fatalf("重复引导返回 %d", got)
		}
	}
	appendIncrements(8)
	epoch, end := aof.Position()
	if epoch != initial.Epoch {
		t.Fatalf("从库加入引发重写 %d -> %d", initial.Epoch, epoch)
	}
	for _, r := range []*repl.Replica{first, second} {
		if st := awaitReplica(t, r, epoch, end); st.Bootstraps != 1 {
			t.Fatalf("加入第二台后重复引导 %+v", st)
		}
	}
	if err := aof.Rewrite(s.rdb); err != nil {
		t.Fatal(err)
	}
	appendIncrements(1)
	newEpoch, end := aof.Position()
	if newEpoch == epoch {
		t.Fatal("主动重写未切换世代")
	}
	for _, r := range []*repl.Replica{first, second} {
		if st := awaitReplica(t, r, newEpoch, end); st.Bootstraps != 2 {
			t.Fatalf("每台应只重引导一次 %+v", st)
		}
	}
	for _, mgr := range []*redis.TenantManager{one, two} {
		tenant, err := mgr.GetTenant("t")
		if err != nil {
			t.Fatal(err)
		}
		if got := tenant.GetDB(0).GetStringKeys()["n"]; got != "11" {
			t.Fatalf("重写后重复或遗漏增量，实际 %s", got)
		}
	}
	ts.CloseClientConnections()
	appendIncrements(1)
	_, end = aof.Position()
	for _, r := range []*repl.Replica{first, second} {
		if st := awaitReplica(t, r, newEpoch, end); st.Bootstraps != 2 {
			t.Fatalf("普通断流应续传 %+v", st)
		}
	}
}

func TestReplicationRejectsMismatchedFilesAndOffsets(t *testing.T) {
	s := replicationServer(t, true)
	if err := s.AOF().Rewrite(s.rdb); err != nil {
		t.Fatal(err)
	}
	epoch, _ := s.AOF().Position()
	if err := s.AOF().AppendTenantDelete("missing"); err != nil {
		t.Fatal(err)
	}
	if got := replicationRequest(s, http.MethodGet, fmt.Sprintf("/api/v1/replication/stream?epoch=%d&offset=1", epoch)); got.Code != http.StatusConflict {
		t.Fatalf("半条记录不能续传，实际 %d", got.Code)
	}
	if err := s.AOF().Rewrite(s.rdb); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/v1/rdb/export?epoch=%d", "/api/v1/replication/stream?offset=0&epoch=%d"} {
		if got := replicationRequest(s, http.MethodGet, fmt.Sprintf(path, epoch)); got.Code != http.StatusConflict {
			t.Fatalf("旧世代访问 %s，实际 %d", path, got.Code)
		}
		current, _ := s.AOF().Position()
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf(path, current), nil)
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set(repl.SourceHeader, "previous-process")
		w := httptest.NewRecorder()
		s.server.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "stale") {
			t.Fatalf("重启后世代数值相同也必须拒绝旧来源，实际 %d", w.Code)
		}
	}
}
