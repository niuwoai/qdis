package api

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

func TestOptionalDiagnosticRoutes(t *testing.T) {
	if logger.L == nil {
		logger.Init()
	}
	manager := redis.NewTenantManagerForPersistence(t.TempDir())
	defer manager.Close()
	control := rand.Text()
	s := NewServer("", control, manager, "", "")
	legacy := s.httpServer()
	s.SetDiagnostics(func(mux *http.ServeMux) {
		mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	})
	enabled := s.httpServer()
	if enabled.WriteTimeout != 10*time.Second || enabled.WriteTimeout != legacy.WriteTimeout {
		t.Fatal("changed legacy server timeout")
	}
	for _, tc := range []struct {
		label, method, path, bearer string
		srv                         *http.Server
		status                      int
	}{
		{"disabled", "GET", "/mcp", "", legacy, 404},
		{"optional", "GET", "/mcp", "", enabled, 204},
		{"nonlocal plaintext", "GET", "/mcp", "", enabled, 403},
		{"tls", "GET", "https://console.invalid/mcp", "", enabled, 204},
		{"no control read", "GET", "/api/v1/status", rand.Text(), enabled, 401},
		{"no control write", "POST", "/api/v1/replication/promote", rand.Text(), enabled, 401},
		{"legacy", "GET", "/api/v1/replication/status", control, enabled, 200},
	} {
		t.Run(tc.label, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.label == "optional" {
				req.RemoteAddr = "127.0.0.1:50123"
			}
			req.Header.Set("X-Forwarded-Proto", "https")
			if tc.bearer != "" {
				req.Header.Set("Authorization", "Bearer "+tc.bearer)
			}
			w := httptest.NewRecorder()
			tc.srv.Handler.ServeHTTP(w, req)
			if w.Code != tc.status || w.Header().Get("X-QLite-Version") != config.Version {
				t.Fatalf("status %d; expected %d and version header", w.Code, tc.status)
			}
		})
	}
}
