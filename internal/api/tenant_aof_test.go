package api

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func newTenantAOFHandlers(t *testing.T) (*Handlers, *persistence.AOF) {
	t.Helper()
	dir := t.TempDir()
	manager := redis.NewTenantManagerForPersistence(filepath.Join(dir, "disk"))
	t.Cleanup(manager.Close)
	aof := persistence.NewAOF(filepath.Join(dir, "appendonly.aof"), persistence.AOFSyncAlways, manager)
	if err := aof.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := aof.Close(); err != nil {
			t.Error(err)
		}
	})
	h := NewHandlers(manager, ":0", filepath.Join(dir, "dump.rdb"))
	h.SetAOF(aof)
	return h, aof
}

func callTenantHandler(t *testing.T, fn http.HandlerFunc, method, body string, want int) {
	t.Helper()
	req := httptest.NewRequest(method, "/api/v1/tenants/t", strings.NewReader(body))
	w := httptest.NewRecorder()
	fn(w, req)
	if w.Code != want {
		t.Fatalf("%s 返回 HTTP %d，期望 %d", method, w.Code, want)
	}
}

const testTenantWithPolicy = `{"instance_id":"t","password":"test-only","storage_mode":"memory","maxmemory_policy":"allkeys-lru","qps_limit":500,"tps_limit":100,"memory_limit_bytes":4096}`

func TestTenantAOFPolicyCreateUpdateReset(t *testing.T) {
	h, aof := newTenantAOFHandlers(t)
	verify := func(want redis.EvictionPolicy, qps int) {
		t.Helper()
		restored := redis.NewTenantManagerForPersistence(t.TempDir())
		defer restored.Close()
		if err := persistence.NewAOF(aof.Path(), persistence.AOFSyncAlways, restored).Replay(); err != nil {
			t.Fatal(err)
		}
		for _, manager := range []*redis.TenantManager{h.manager, restored} {
			tenant, err := manager.GetTenant("t")
			if err != nil {
				t.Fatal(err)
			}
			if tenant.EvictionPolicy() != want || tenant.GetQPSLimit() != qps {
				t.Fatalf("租户策略或配额不一致，取得 %s 和 %d", tenant.EvictionPolicy(), tenant.GetQPSLimit())
			}
		}
	}
	callTenantHandler(t, h.CreateTenant, http.MethodPost, testTenantWithPolicy, http.StatusOK)
	verify(redis.EvictAllKeysLRU, 500)
	callTenantHandler(t, h.UpdateTenant, http.MethodPatch, `{"maxmemory_policy":"volatile-ttl"}`, http.StatusOK)
	verify(redis.EvictVolatileTTL, 500)
	callTenantHandler(t, h.UpdateTenant, http.MethodPatch, `{"qps_limit":900}`, http.StatusOK)
	verify(redis.EvictVolatileTTL, 900)
	callTenantHandler(t, h.UpdateTenant, http.MethodPatch, `{"maxmemory_policy":""}`, http.StatusOK)
	verify(redis.EvictNone, 900)
	callTenantHandler(t, h.DeleteTenant, http.MethodDelete, "", http.StatusNoContent)
	restored := redis.NewTenantManagerForPersistence(t.TempDir())
	defer restored.Close()
	if err := persistence.NewAOF(aof.Path(), persistence.AOFSyncAlways, restored).Replay(); err != nil {
		t.Fatal(err)
	}
	if restored.GetTenantCount() != 0 || h.manager.GetTenantCount() != 0 {
		t.Fatal("已删除的租户仍然存在")
	}
}

func TestTenantPatchRejectsWholeChangeBeforeAppend(t *testing.T) {
	h, aof := newTenantAOFHandlers(t)
	callTenantHandler(t, h.CreateTenant, http.MethodPost, testTenantWithPolicy, http.StatusOK)
	tenant, err := h.manager.GetTenant("t")
	if err != nil {
		t.Fatal(err)
	}
	_, before := aof.Position()
	callTenantHandler(t, h.CreateTenant, http.MethodPost, testTenantWithPolicy, http.StatusConflict)
	for _, body := range []string{
		`{"memory_limit_bytes":8192,"qps_limit":900,"tps_limit":0}`,
		`{"qps_limit":900,"maxmemory_policy":"unsupported"}`,
		`{"qps_limit":900,"tps_limit":300,"maxmemory_policy":"noeviction","password":""}`,
	} {
		callTenantHandler(t, h.UpdateTenant, http.MethodPatch, body, http.StatusBadRequest)
		if tenant.GetMemoryLimit() != 4096 || tenant.GetQPSLimit() != 500 || tenant.GetTPSLimit() != 100 || tenant.EvictionPolicy() != redis.EvictAllKeysLRU {
			t.Fatal("非法请求留下了部分配置变更")
		}
		if _, after := aof.Position(); after != before {
			t.Fatal("校验失败仍然记录了租户变更")
		}
	}
}

func TestTenantHandlersRejectFailedAOFAppend(t *testing.T) {
	h, aof := newTenantAOFHandlers(t)
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	callTenantHandler(t, h.CreateTenant, http.MethodPost, testTenantWithPolicy, http.StatusServiceUnavailable)
	if h.manager.GetTenantCount() != 0 {
		t.Fatal("日志失败却发布了新租户")
	}
	if err := h.manager.CreateTenant("t", "test-only", 4096, 500, 100); err != nil {
		t.Fatal(err)
	}
	callTenantHandler(t, h.UpdateTenant, http.MethodPatch, `{"memory_limit_bytes":8192,"qps_limit":900,"tps_limit":200,"maxmemory_policy":"allkeys-lru","password":"test-update"}`, http.StatusServiceUnavailable)
	callTenantHandler(t, h.DeleteTenant, http.MethodDelete, "", http.StatusServiceUnavailable)
	tenant, err := h.manager.GetTenant("t")
	if err != nil {
		t.Fatalf("日志失败却删除了原租户: %v", err)
	}
	if tenant.GetMemoryLimit() != 4096 || tenant.GetQPSLimit() != 500 || tenant.GetTPSLimit() != 100 || tenant.EvictionPolicy() != redis.EvictNone || !tenant.CheckPassword("test-only") {
		t.Fatal("日志失败却修改了租户配置")
	}
}
