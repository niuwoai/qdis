package repl

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func waitReplicaState(t *testing.T, r *Replica, ready func(Status) bool) Status {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st := r.Snapshot(); ready(st) {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待复制状态超时 %+v", r.Snapshot())
	return Status{}
}

func testSource(t *testing.T, snapshot []byte, end int64, stream http.HandlerFunc) (*Replica, *redis.TenantManager, int64) {
	t.Helper()
	dir := t.TempDir()
	source := redis.NewTenantManagerForPersistence(dir)
	defer source.Close()
	path := filepath.Join(dir, "snapshot.rdb")
	journal := filepath.Join(dir, "snapshot.aof")
	if err := persistence.NewRDB(path, 1, source).PreparePromotion(journal); err != nil {
		t.Fatal(err)
	}
	header, err := os.ReadFile(journal)
	if err != nil {
		t.Fatal(err)
	}
	end += int64(len(header))
	if snapshot == nil {
		snapshot, err = os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1/replication/bootstrap" {
			fmt.Fprint(w, `{"source_id":"test","epoch":1,"offset":0,"bound_snapshot":true}`)
			return
		}
		if req.Header.Get(SourceHeader) != "test" || req.URL.Query().Get("epoch") != "1" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set(EpochHeader, "1")
		w.Header().Set(SourceHeader, "test")
		w.Header().Set(EndHeader, strconv.FormatInt(end, 10))
		switch req.URL.Path {
		case "/api/v1/rdb/export":
			w.Write(snapshot)
		case "/api/v1/replication/stream":
			if req.URL.Query().Get("offset") == "0" {
				if _, err := w.Write(header); err != nil {
					return
				}
			}
			stream(w, req)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	mgr := redis.NewTenantManagerForPersistence(dir)
	if err := mgr.CreateTenant("original", rand.Text(), 1<<20, 1000, 1000); err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(dir, "local.rdb")
	if err := persistence.NewRDB(path+".bak", 1, mgr).Dump(); err != nil {
		t.Fatal(err)
	}
	r := Start(srv.URL, rand.Text(), mgr, persistence.NewRDB(path, 1, mgr), path)
	t.Cleanup(func() {
		r.Stop()
		mgr.Close()
		r.ReleaseStorage()
	})
	return r, mgr, end
}

func TestReplicaRejectsInconsistentBinding(t *testing.T) {
	for _, tc := range []struct{ name, bootstrap string }{
		{"no binding", `{"source_id":"test","epoch":1,"offset":0}`},
		{"no identity", `{"bound_snapshot":true,"epoch":1,"offset":0}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/api/v1/replication/bootstrap" {
					t.Error("inconsistent binding should fail before export")
					w.WriteHeader(http.StatusConflict)
					return
				}
				fmt.Fprint(w, tc.bootstrap)
			}))
			defer srv.Close()
			mgr := redis.NewTenantManagerForPersistence(t.TempDir())
			defer mgr.Close()
			path := filepath.Join(t.TempDir(), "local.rdb")
			r := Start(srv.URL, rand.Text(), mgr, persistence.NewRDB(path, 1, mgr), path)
			defer r.Stop()
			st := waitReplicaState(t, r, func(st Status) bool { return st.LastError != "" })
			if st.Bootstraps != 0 || st.Synchronized || !errors.Is(r.StopForPromotion(), ErrNotSynchronized) {
				t.Fatal("invalid binding accepted")
			}
		})
	}
}

func TestPromotionRejectsCorruptSnapshotAndPreservesView(t *testing.T) {
	r, mgr, _ := testSource(t, []byte("corrupt"), 0, func(w http.ResponseWriter, req *http.Request) {
		t.Error("快照无效时不应发起拉流")
	})
	waitReplicaState(t, r, func(st Status) bool { return st.LastError != "" })
	if err := r.StopForPromotion(); !errors.Is(err, ErrNotSynchronized) {
		t.Fatalf("下载失败或回退本地旧备份后不能提升，实际 %v", err)
	}
	if _, err := mgr.GetTenant("original"); err != nil {
		t.Fatalf("坏快照不应替换在线租户 %v", err)
	}
}

func TestPromotionRequiresKnownTailAndAllowsFailover(t *testing.T) {
	const record = "{\"type\":\"tenant_delete\",\"instance_id\":\"absent\"}\n"
	release := make(chan struct{})
	r, mgr, end := testSource(t, nil, int64(len(record)), func(w http.ResponseWriter, req *http.Request) {
		w.(http.Flusher).Flush()
		select {
		case <-release:
			fmt.Fprint(w, record)
		case <-req.Context().Done():
		}
	})
	waitReplicaState(t, r, func(st Status) bool { return st.Linked })
	if err := r.StopForPromotion(); !errors.Is(err, ErrNotSynchronized) {
		t.Fatalf("未追平已知增量时应拒绝提升，实际 %v", err)
	}
	if _, err := mgr.GetTenant("original"); err != nil {
		t.Fatalf("未追平不应切换读视图 %v", err)
	}
	close(release)
	st := waitReplicaState(t, r, func(st Status) bool { return st.Synchronized && !st.Linked })
	if st.KnownEnd != end || st.LagBytes == nil || *st.LagBytes != 0 || st.LastAppliedAt == "" || st.Offset != end || st.AppliedTotal != 1 || mgr.GetTenantCount() != 0 {
		t.Fatalf("本地状态未收敛 %+v", st)
	}
	if err := r.StopForPromotion(); err != nil {
		t.Fatalf("有有效基线时允许在上游断开后接管 %v", err)
	}
}

func TestBadStreamInvalidatesPreviouslyVerifiedBaseline(t *testing.T) {
	for _, tc := range []struct{ name, record string }{
		{"解码失败", "bad\n"},
		{"应用失败", "{\"type\":\"redis\",\"instance_id\":\"absent\",\"command\":\"SET\",\"args\":[\"key\",\"value\"]}\n"},
		{"不完整增量", "{\"type\":"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			r, _, _ := testSource(t, nil, 0, func(w http.ResponseWriter, req *http.Request) {
				w.(http.Flusher).Flush()
				select {
				case <-release:
					fmt.Fprint(w, tc.record)
				case <-req.Context().Done():
				}
			})
			waitReplicaState(t, r, func(st Status) bool { return st.Synchronized })
			close(release)
			waitReplicaState(t, r, func(st Status) bool { return !st.Linked && st.LastError != "" })
			if err := r.StopForPromotion(); !errors.Is(err, ErrNotSynchronized) {
				t.Fatalf("复制状态已失效，仍允许提升 %v", err)
			}
		})
	}
}

func TestReplicaAcceptsRecordAbove32MiB(t *testing.T) {
	const blocks = 33
	const record = "{\"type\":\"tenant_delete\",\"instance_id\":\"absent\"}\n"
	padding := []byte(strings.Repeat(" ", 1<<20))
	size := int64(blocks*len(padding) + len(record))
	r, _, end := testSource(t, nil, size, func(w http.ResponseWriter, req *http.Request) {
		for range blocks {
			if _, err := w.Write(padding); err != nil {
				return
			}
		}
		fmt.Fprint(w, record)
		w.(http.Flusher).Flush()
		<-req.Context().Done()
	})
	// 竞态检测下解析超大 JSON 可能耗时远超普通记录。只校验完整性，不设吞吐门槛。
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		st := r.Snapshot()
		if st.Synchronized && st.Offset == end && st.AppliedTotal == 1 {
			return
		}
		if st.LastError != "" {
			t.Fatalf("大记录复制中断 %+v", st)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("大记录未完整应用 %+v", r.Snapshot())
}
