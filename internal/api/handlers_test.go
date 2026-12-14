package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func TestUpdateTenantRejectsInvalidLimitsAndEmptyPassword(t *testing.T) {
	manager := redis.NewTenantManager()
	if err := manager.CreateTenant("tenant-a", "secret", 1024, 10, 5); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	defer manager.DeleteTenant("tenant-a")
	h := NewHandlers(manager, ":16379", "./dump.rdb")

	cases := []string{
		`{"memory_limit_bytes":0}`,
		`{"qps_limit":0}`,
		`{"tps_limit":0}`,
		`{"password":""}`,
	}

	for _, body := range cases {
		req := httptest.NewRequest(http.MethodPatch, "/api/v1/tenants/tenant-a", bytes.NewBufferString(body))
		w := httptest.NewRecorder()

		h.UpdateTenant(w, req)

		if w.Code != http.StatusBadRequest {
			t.Fatalf("UpdateTenant(%s) status = %d, want %d", body, w.Code, http.StatusBadRequest)
		}
		if !strings.Contains(w.Body.String(), "error") {
			t.Fatalf("UpdateTenant(%s) body = %q, want error response", body, w.Body.String())
		}
	}
}

func TestExportRDBServesPrimarySnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")
	body := []byte(`{"version":1}`)
	if err := os.WriteFile(path, body, 0644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	h := NewHandlers(redis.NewTenantManager(), ":16379", path)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/rdb/export", nil)
	w := httptest.NewRecorder()

	h.ExportRDB(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("ExportRDB() status = %d, want 200", w.Code)
	}
	if got := w.Body.String(); got != string(body) {
		t.Fatalf("ExportRDB() body = %q, want %q", got, string(body))
	}
	if got := w.Header().Get("Content-Disposition"); !strings.Contains(got, "dump.rdb") {
		t.Fatalf("Content-Disposition = %q, want dump.rdb", got)
	}
}

func TestExportRDBFallsBackToBackupSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")
	body := []byte(`{"version":1,"backup":true}`)
	if err := os.WriteFile(path+".bak", body, 0644); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	h := NewHandlers(redis.NewTenantManager(), ":16379", path)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/rdb/export", nil)
	w := httptest.NewRecorder()

	h.ExportRDB(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("ExportRDB() status = %d, want 200", w.Code)
	}
	if got := w.Body.String(); got != string(body) {
		t.Fatalf("ExportRDB() body = %q, want %q", got, string(body))
	}
	if got := w.Header().Get("X-RDB-Backup"); got != "true" {
		t.Fatalf("X-RDB-Backup = %q, want true", got)
	}
}

func TestRewriteAOFRequiresEnabledAOF(t *testing.T) {
	h := NewHandlers(redis.NewTenantManager(), ":16379", filepath.Join(t.TempDir(), "dump.rdb"))
	req := httptest.NewRequest(http.MethodPost, "/api/v1/aof/rewrite", nil)
	w := httptest.NewRecorder()

	h.RewriteAOF(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("RewriteAOF() status = %d, want 503", w.Code)
	}
}

func TestRewriteAOFCompactsLog(t *testing.T) {
	dir := t.TempDir()
	manager := redis.NewTenantManager()
	if err := manager.CreateTenant("tenant-a", "secret", 4096, 100, 100); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	aof := persistence.NewAOF(filepath.Join(dir, "appendonly.aof"), persistence.AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatalf("AOF Open() error = %v", err)
	}
	defer aof.Close()
	if err := aof.AppendTenantCreate("tenant-a", "secret", 4096, 100, 100); err != nil {
		t.Fatalf("AppendTenantCreate() error = %v", err)
	}
	rdb := persistence.NewRDB(filepath.Join(dir, "dump.rdb"), 1, manager)
	h := NewHandlers(manager, ":16379", filepath.Join(dir, "dump.rdb"))
	h.SetAOF(aof)
	h.SetRDB(rdb)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/aof/rewrite", nil)
	w := httptest.NewRecorder()

	h.RewriteAOF(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("RewriteAOF() status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	info, err := os.Stat(filepath.Join(dir, "appendonly.aof"))
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("missing AOF generation record after rewrite")
	}
	restored := redis.NewTenantManagerForPersistence(t.TempDir())
	defer restored.Close()
	if err := persistence.NewRDB(rdb.Path(), 1, restored).LoadForAOF(aof.Path()); err != nil {
		t.Fatal(err)
	}
	if restored.GetTenantCount() != 1 {
		t.Fatal("tenant was not folded into snapshot")
	}
	if err := persistence.NewAOF(aof.Path(), persistence.AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
}
