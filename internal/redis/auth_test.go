package redis

import (
	"testing"
	"time"
)

func TestConnStatsDoNotDropAuthenticatedIdleConnection(t *testing.T) {
	conn := &mockConn{}
	// lastUsed 打点已随热路径优化移除（写而不读，白付 time.Now）；
	// 本用例的意图不变：长时间闲置的连接不能丢失认证上下文。
	ctx := &connCtx{
		instanceID:    "tenant-a",
		authenticated: true,
		remoteAddr:    "127.0.0.1:12345",
	}
	setConnCtx(conn, ctx)
	defer removeConnCtx(conn)

	touchConnStats()

	if !isAuthenticated(conn) {
		t.Fatal("authenticated idle connection lost its context")
	}
	if got := getInstanceID(conn); got != "tenant-a" {
		t.Fatalf("instance id = %q, want tenant-a", got)
	}
}

func TestSecurityGuardCleansExpiredRateState(t *testing.T) {
	g := &SecurityGuard{
		authFails:       make(map[string]*authFailTracker),
		unauthCmdCounts: make(map[string]int),
		unauthCmdWindow: make(map[string]time.Time),
	}
	old := time.Now().Add(-10 * time.Minute)
	g.authFails["192.0.2.1"] = &authFailTracker{failCount: 1, windowStart: old, lockUntil: old}
	g.unauthCmdCounts["192.0.2.1"] = 10
	g.unauthCmdWindow["192.0.2.1"] = old

	if limited := g.CheckUnauthCmdRate("192.0.2.2:10000"); limited {
		t.Fatal("fresh IP should not be rate limited")
	}
	if len(g.authFails) != 0 {
		t.Fatalf("auth failure state was not cleaned: %d entries", len(g.authFails))
	}
	if _, ok := g.unauthCmdCounts["192.0.2.1"]; ok {
		t.Fatal("expired unauth command counter was not cleaned")
	}
}
