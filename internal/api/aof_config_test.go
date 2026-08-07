package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func TestAOFConfigRequiresAOF(t *testing.T) {
	h := NewHandlers(redis.NewTenantManager(), ":16379", "./dump.rdb")
	req := httptest.NewRequest(http.MethodGet, "/api/v1/aof/config", nil)
	w := httptest.NewRecorder()
	h.AOFConfig(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.Code)
	}
}

func TestAOFConfigGetAndPut(t *testing.T) {
	dir := t.TempDir()
	manager := redis.NewTenantManager()
	defer manager.Close()
	aof := persistence.NewAOF(filepath.Join(dir, "appendonly.aof"), persistence.AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	rdb := persistence.NewRDB(filepath.Join(dir, "dump.rdb"), 0, manager)
	aof.EnableAutoRewrite(64<<20, rdb)

	h := NewHandlers(manager, ":16379", filepath.Join(dir, "dump.rdb"))
	h.SetAOF(aof)
	h.SetRDB(rdb)

	get := func() AOFConfigResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/aof/config", nil)
		w := httptest.NewRecorder()
		h.AOFConfig(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("GET status = %d body = %s", w.Code, w.Body.String())
		}
		var resp AOFConfigResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		return resp
	}

	if resp := get(); resp.AutoRewriteBytes != 64<<20 {
		t.Fatalf("auto_rewrite_bytes = %d, want %d", resp.AutoRewriteBytes, 64<<20)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/aof/config", bytes.NewBufferString(`{"auto_rewrite_bytes":0}`))
	w := httptest.NewRecorder()
	h.AOFConfig(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("PUT status = %d body = %s", w.Code, w.Body.String())
	}
	if resp := get(); resp.AutoRewriteBytes != 0 {
		t.Fatalf("auto_rewrite_bytes after disable = %d, want 0", resp.AutoRewriteBytes)
	}

	// 非法值与缺字段
	for _, body := range []string{`{"auto_rewrite_bytes":-1}`, `{}`, `not-json`} {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/aof/config", bytes.NewBufferString(body))
		w := httptest.NewRecorder()
		h.AOFConfig(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("PUT %q status = %d, want 400", body, w.Code)
		}
	}
}
