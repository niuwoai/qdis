package api

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

// API 限速：每 IP 每分钟请求数
const apiRequestsPerMinute = 120

type apiRateLimitEntry struct {
	count    int
	windowAt time.Time
}

// apiRateLimiter API 按 IP 限速
type apiRateLimiter struct {
	mu     sync.Mutex
	byIP   map[string]*apiRateLimitEntry
	limit  int
	window time.Duration
}

var apiLimiter = &apiRateLimiter{
	byIP:   make(map[string]*apiRateLimitEntry),
	limit:  apiRequestsPerMinute,
	window: time.Minute,
}

func (rl *apiRateLimiter) allow(ip string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	e, ok := rl.byIP[ip]
	if !ok {
		rl.byIP[ip] = &apiRateLimitEntry{count: 1, windowAt: now}
		return true
	}

	if now.Sub(e.windowAt) >= rl.window {
		e.count = 1
		e.windowAt = now
		return true
	}

	e.count++
	if e.count > rl.limit {
		return false
	}
	return true
}

// getClientIP 从请求中提取客户端 IP
func getClientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		// 取第一个（最原始客户端）
		if idx := strings.Index(xff, ","); idx >= 0 {
			return strings.TrimSpace(xff[:idx])
		}
		return strings.TrimSpace(xff)
	}
	if xrip := r.Header.Get("X-Real-IP"); xrip != "" {
		return xrip
	}
	addr := r.RemoteAddr
	if idx := strings.LastIndex(addr, ":"); idx >= 0 {
		return addr[:idx]
	}
	return addr
}

// RateLimitMiddleware 按 IP 限速中间件
func RateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := getClientIP(r)
		if !apiLimiter.allow(ip) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":"rate limit exceeded"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}
