package api

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// AuthMiddleware 认证中间件
func AuthMiddleware(token string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// 空 token 必须拒绝（防止未配置时误放行）
			if token == "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				w.Write([]byte(`{"error":"CONTROL_TOKEN not configured"}`))
				return
			}

			// 检查 Authorization header
			authHeader := r.Header.Get("Authorization")
			if authHeader != "" {
				if strings.HasPrefix(authHeader, "Bearer ") {
					providedToken := strings.TrimPrefix(authHeader, "Bearer ")
					if constantTimeEqual(providedToken, token) {
						next.ServeHTTP(w, r)
						return
					}
				}
			}

			// 检查 X-API-Key header
			apiKey := r.Header.Get("X-API-Key")
			if constantTimeEqual(apiKey, token) {
				next.ServeHTTP(w, r)
				return
			}

			// 认证失败
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":"unauthorized"}`))
		})
	}
}

func constantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
