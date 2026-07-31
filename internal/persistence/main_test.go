package persistence

import (
	"os"
	"testing"

	"qlite-redis/internal/redis"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "qdis-persistence-disk-kv-")
	if err != nil {
		panic(err)
	}
	redis.ConfigureDiskKVBasePath(dir)
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
