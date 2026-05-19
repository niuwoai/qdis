package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGetClientIPHandlesIPv6RemoteAddr(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/health", nil)
	req.RemoteAddr = "[2001:db8::1]:12345"

	got := getClientIP(req)
	if got != "2001:db8::1" {
		t.Fatalf("getClientIP() = %q, want IPv6 host", got)
	}
}

func TestAPIRateLimiterCleansExpiredEntries(t *testing.T) {
	now := time.Now()
	rl := &apiRateLimiter{
		byIP: map[string]*apiRateLimitEntry{
			"192.0.2.1": {count: 1, windowAt: now.Add(-20 * time.Minute), lastSeen: now.Add(-20 * time.Minute)},
		},
		limit:  1,
		window: time.Minute,
	}

	if !rl.allow("192.0.2.2") {
		t.Fatal("allow() rejected first request for a fresh IP")
	}
	if _, ok := rl.byIP["192.0.2.1"]; ok {
		t.Fatal("allow() did not remove expired rate-limit entry")
	}
}
