// 放在 testdata 下，避免没有可选客户端依赖时影响服务的常规 go test。
package clients

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestP1GoRedis(t *testing.T) {
	t.Chdir(t.TempDir())
	fmt.Println("P1 version", redis.Version())
	if os.Getenv("P1_MODE") == "probe" {
		return
	}
	ctx := t.Context()
	key := os.Getenv("P1_KEY")
	db, err := strconv.Atoi(os.Getenv("P1_DB"))
	if err != nil {
		t.Fatal("invalid test database")
	}
	seconds, err := strconv.Atoi(os.Getenv("P1_TIMEOUT"))
	if err != nil {
		t.Fatal("invalid test timeout")
	}
	timeout := time.Duration(seconds) * time.Second
	client := redis.NewClient(&redis.Options{
		Addr:     net.JoinHostPort("127.0.0.1", os.Getenv("P1_PORT")),
		Username: os.Getenv("P1_USER"), Password: os.Getenv("P1_PASSWORD"),
		Protocol: 3, DB: db, PoolSize: 1,
		DialTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout,
	})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error("close failed")
		}
	})
	first, err := client.Do(ctx, "CLIENT", "ID").Int64()
	if err != nil || first <= 0 || client.Ping(ctx).Val() != "PONG" || client.Get(ctx, key).Val() != "40" {
		t.Fatal("handshake failed")
	}
	fmt.Println("P1 handshake")

	pipe := client.Pipeline()
	count := pipe.Incr(ctx, key)
	value := pipe.Get(ctx, key)
	missing := pipe.Get(ctx, key+":missing")
	replies, err := pipe.Exec(ctx)
	if err != redis.Nil || len(replies) != 3 || count.Val() != 41 || value.Val() != "41" || missing.Err() != redis.Nil {
		t.Fatal("pipeline failed")
	}
	fmt.Println("P1 pipeline")

	tx := client.TxPipeline()
	count = tx.Incr(ctx, key)
	value = tx.Get(ctx, key)
	replies, err = tx.Exec(ctx)
	if err != nil || len(replies) != 2 || count.Val() != 42 || value.Val() != "42" || client.Get(ctx, key).Val() != "42" {
		t.Fatal("transaction failed")
	}
	fmt.Println("P1 transaction")

	// 由节点关闭连接，再在同一个客户端上读，要求重新认证、选库并获得新 ID。
	if reply, err := client.Do(ctx, "QUIT").Text(); err != nil || reply != "OK" {
		t.Fatal("quit failed")
	}
	second, err := client.Do(ctx, "CLIENT", "ID").Int64()
	if err != nil || second <= 0 || second == first || client.Get(ctx, key).Val() != "42" {
		t.Fatal("reconnect failed")
	}
	fmt.Println("P1 reconnect")
}
