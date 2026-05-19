package persistence

import (
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

func TestNewRDBDefaultsNonPositiveInterval(t *testing.T) {
	rdb := NewRDB("dump.rdb", 0, redis.NewTenantManager())

	if rdb.interval != 5*time.Minute {
		t.Fatalf("interval = %s, want 5m", rdb.interval)
	}
}
