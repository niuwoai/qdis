package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qlite-redis/internal/persistence"
	"qlite-redis/internal/redis"
)

func TestTenantVersionedPatch(t *testing.T) {
	for _, logging := range []bool{false, true} {
		t.Run(fmt.Sprint(logging), func(t *testing.T) {
			h, log := newTenantAOFHandlers(t)
			if !logging {
				h.SetAOF(nil)
			}
			callTenantHandler(t, h.CreateTenant, http.MethodPost, testTenantWithPolicy, http.StatusOK)
			tenant, _ := h.manager.GetTenant("t")
			const path = "/api/v1/tenants/t"
			get := func() TenantResponse {
				w := httptest.NewRecorder()
				h.GetTenant(w, httptest.NewRequest(http.MethodGet, path, nil))
				var resp TenantResponse
				if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.ConfigVersion == "" {
					t.Fatal("缺少配置版本")
				}
				return resp
			}
			initial := get()
			start := make(chan struct{})
			results := make(chan int, 2)
			for _, limit := range []int{600, 800} {
				go func() {
					body := fmt.Sprintf(`{"config_version":%q,"qps_limit":%d,"tps_limit":%d}`, initial.ConfigVersion, limit, limit/2)
					w := httptest.NewRecorder()
					<-start
					h.UpdateTenant(w, httptest.NewRequest(http.MethodPatch, path, strings.NewReader(body)))
					results <- w.Code
				}()
			}
			close(start)
			codes := map[int]int{}
			for range 2 {
				codes[<-results]++
			}
			current := get()
			if codes[200] != 1 || codes[409] != 1 || current.ConfigVersion == initial.ConfigVersion || current.QPSLimit != 2*current.TPSLimit {
				t.Fatalf("配置未按版本发布，响应码 %v", codes)
			}
			_, before := log.Position()
			callTenantHandler(t, h.UpdateTenant, http.MethodPatch, fmt.Sprintf(`{"config_version":%q,"tps_limit":1}`, initial.ConfigVersion), 409)
			for _, invalid := range []string{`{"qps_limit":1,"typo":1}`, `{"qps_limit":1} {}`, `{}`, `{"tps_limit":0,"qps_limit":9}`} {
				callTenantHandler(t, h.UpdateTenant, http.MethodPatch, invalid, 400)
			}
			if _, after := log.Position(); after != before || tenant.Config().Version != current.ConfigVersion {
				t.Fatal("被拒绝的更新修改了日志或配置")
			}
			if logging {
				m := redis.NewTenantManagerForPersistence(t.TempDir())
				defer m.Close()
				if err := persistence.NewAOF(log.Path(), persistence.AOFSyncAlways, m).Replay(); err != nil {
					t.Fatal(err)
				}
				r, err := m.GetTenant("t")
				if err != nil || r.GetQPSLimit() != current.QPSLimit || r.GetTPSLimit() != current.TPSLimit || r.Config().Version == current.ConfigVersion {
					t.Fatal("回放后配额或配置版本不正确")
				}
			}
		})
	}
}
