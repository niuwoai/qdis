package redis

import (
	"testing"

	"github.com/tidwall/redcon"
)

func TestDispatchSETBorrowedKeyGetsStableStorage(t *testing.T) {
	server, tenant, db := newTestServer(t)
	conn := &captureConn{}
	conn.ctx = &connCtx{
		instanceID:    "t",
		authenticated: true,
		remoteAddr:    "127.0.0.1:0",
		id:            int(connSeq.Add(1)),
	}

	const originalKey = "borrowed-key"
	key := []byte(originalKey)
	server.dispatch(conn, redcon.Command{Args: [][]byte{
		[]byte("SET"),
		key,
		[]byte("first"),
	}})
	copy(key, "changed-key!")

	if reply, null := run(server, tenant, db, "GET", originalKey); null || reply != "first" {
		t.Fatalf("新 key 被读缓冲改写后 GET = %q, null=%v", reply, null)
	}

	// 覆盖已有 key 时不会再复制 key；新增 TTL 仍必须使用 entries/order
	// 中的稳定字符串，不能把第二帧的临时缓冲留在 ttlKeys。
	key = []byte(originalKey)
	server.dispatch(conn, redcon.Command{Args: [][]byte{
		[]byte("SET"),
		key,
		[]byte("second"),
		[]byte("EX"),
		[]byte("60"),
	}})
	copy(key, "mutated-key!")

	if reply, null := run(server, tenant, db, "GET", originalKey); null || reply != "second" {
		t.Fatalf("覆盖 key 被读缓冲改写后 GET = %q, null=%v", reply, null)
	}
	if _, ok := db.ttlKeys[originalKey]; !ok {
		t.Fatal("SET EX 没有把 TTL 绑定到稳定 key")
	}
	if _, ok := db.ttlKeys["mutated-key!"]; ok {
		t.Fatal("ttlKeys 留住了 redcon 临时读缓冲")
	}
}
