package redis

import (
	"fmt"
	"sort"
	"testing"
)

// scanConn 收集 SCAN 的两段式响应：游标 + key 列表
type scanConn struct {
	replayConn
	items []string
	err   string
}

func (c *scanConn) WriteError(msg string)       { c.err = msg }
func (c *scanConn) WriteBulkString(bulk string) { c.items = append(c.items, bulk) }
func (c *scanConn) WriteBulk(bulk []byte)       { c.items = append(c.items, string(bulk)) }

func scanOnce(s *Server, tenant *TenantStore, db *RedisDB, args ...string) (string, []string, string) {
	c := &scanConn{}
	s.routeCommand(c, tenant, db, "SCAN", args)
	if c.err != "" {
		return "", nil, c.err
	}
	if len(c.items) == 0 {
		return "", nil, ""
	}
	return c.items[0], c.items[1:], ""
}

// scanAll 完整迭代一轮 SCAN，返回收集到的 key 与调用次数
func scanAll(t *testing.T, s *Server, tenant *TenantStore, db *RedisDB, extra ...string) ([]string, int) {
	t.Helper()
	cursor, calls := "0", 0
	var all []string
	for {
		args := append([]string{cursor}, extra...)
		next, keys, errMsg := scanOnce(s, tenant, db, args...)
		if errMsg != "" {
			t.Fatalf("SCAN 报错: %s", errMsg)
		}
		all = append(all, keys...)
		calls++
		cursor = next
		if cursor == "0" {
			return all, calls
		}
		if calls > 10000 {
			t.Fatal("SCAN 没有收敛，游标未回到 0")
		}
	}
}

func TestScanIsIncrementalAndComplete(t *testing.T) {
	s, tenant, db := newTestServer(t)

	const total = 1000
	for i := 0; i < total; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "v")
	}

	// 单次调用必须是有界的，而不是把整个 keyspace 一次吐出来
	_, keys, _ := scanOnce(s, tenant, db, "0", "COUNT", "10")
	if len(keys) > 10 {
		t.Fatalf("SCAN COUNT 10 单次返回了 %d 个 key，应当有界", len(keys))
	}

	all, calls := scanAll(t, s, tenant, db, "COUNT", "10")
	if calls < total/10 {
		t.Fatalf("调用次数 %d 明显偏少，游标可能没有真正推进", calls)
	}

	seen := make(map[string]int, len(all))
	for _, k := range all {
		seen[k]++
	}
	if len(seen) != total {
		t.Fatalf("完整迭代应覆盖 %d 个 key，实际 %d 个", total, len(seen))
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("key %s 被返回了 %d 次，静态 keyspace 上不应重复", k, n)
		}
	}
}

func TestScanRespectsMatchAndType(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "user:1", "v")
	run(s, tenant, db, "SET", "user:2", "v")
	run(s, tenant, db, "SET", "order:1", "v")
	run(s, tenant, db, "RPUSH", "queue", "a")

	matched, _ := scanAll(t, s, tenant, db, "COUNT", "100", "MATCH", "user:*")
	sort.Strings(matched)
	if len(matched) != 2 || matched[0] != "user:1" || matched[1] != "user:2" {
		t.Fatalf("MATCH user:* 期望命中 2 个，实际 %v", matched)
	}

	lists, _ := scanAll(t, s, tenant, db, "COUNT", "100", "TYPE", "list")
	if len(lists) != 1 || lists[0] != "queue" {
		t.Fatalf("TYPE list 期望只命中 queue，实际 %v", lists)
	}
}

func TestScanRejectsBadArguments(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if _, _, errMsg := scanOnce(s, tenant, db, "abc"); errMsg != "ERR invalid cursor" {
		t.Fatalf("非法游标应报错，实际 %q", errMsg)
	}
	if _, _, errMsg := scanOnce(s, tenant, db, "0", "COUNT", "0"); errMsg != errMsgSyntax {
		t.Fatalf("COUNT 0 应报语法错误，实际 %q", errMsg)
	}
	if _, _, errMsg := scanOnce(s, tenant, db, "0", "BOGUS", "x"); errMsg != errMsgSyntax {
		t.Fatalf("未知选项应报语法错误，实际 %q", errMsg)
	}
	// 越界游标要能安全收敛，而不是死循环或 panic
	if next, _, errMsg := scanOnce(s, tenant, db, "999999"); errMsg != "" || next != "0" {
		t.Fatalf("越界游标应直接结束迭代，实际 next=%q err=%q", next, errMsg)
	}
}

func TestScanSkipsDeletedKeys(t *testing.T) {
	s, tenant, db := newTestServer(t)
	for i := 0; i < 50; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "v")
	}
	for i := 0; i < 50; i += 2 {
		run(s, tenant, db, "DEL", fmt.Sprintf("k:%d", i))
	}

	all, _ := scanAll(t, s, tenant, db, "COUNT", "10")
	if len(all) != 25 {
		t.Fatalf("删除一半后应剩 25 个 key，实际 %d 个: %v", len(all), all)
	}
	for _, k := range all {
		if !db.KeyExists(k) {
			t.Fatalf("SCAN 返回了已删除的 key: %s", k)
		}
	}
}

func TestMatchGlobPattern(t *testing.T) {
	cases := []struct {
		pattern string
		input   string
		want    bool
	}{
		{"*", "anything", true},
		{"user:*", "user:1", true},
		{"user:*", "order:1", false},
		{"*:1", "user:1", true},
		{"*ser*", "user:1", true},
		{"h?llo", "hello", true},
		{"h?llo", "hallo", true},
		{"h?llo", "heello", false},
		{"h[ae]llo", "hello", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"k[a-c]", "kb", true},
		{"k[a-c]", "kd", false},
		{`h\*llo`, "h*llo", true},
		{`h\*llo`, "hello", false},
		{"", "", true},
		{"", "x", false},
		{"a**b", "ab", true},
		{"a**b", "axxxb", true},
	}
	for _, tc := range cases {
		t.Run(tc.pattern+"|"+tc.input, func(t *testing.T) {
			if got := matchGlobPattern(tc.pattern, tc.input); got != tc.want {
				t.Fatalf("matchGlobPattern(%q, %q) = %v，期望 %v", tc.pattern, tc.input, got, tc.want)
			}
		})
	}
}

func TestWrongTypeIsReportedForEveryType(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "RPUSH", "mylist", "a")

	// INCR 曾会把 list 静默改写成计数器，这是最危险的一种类型混淆
	cases := []struct {
		cmd  string
		args []string
	}{
		{"GET", []string{"mylist"}},
		{"INCR", []string{"mylist"}},
		{"INCRBY", []string{"mylist", "1"}},
		{"DECR", []string{"mylist"}},
		{"HGET", []string{"mylist", "f"}},
		{"HSET", []string{"mylist", "f", "v"}},
		{"HGETALL", []string{"mylist"}},
		{"SADD", []string{"mylist", "m"}},
		{"SMEMBERS", []string{"mylist"}},
		{"ZADD", []string{"mylist", "1", "m"}},
		{"ZRANGE", []string{"mylist", "0", "-1"}},
		{"XADD", []string{"mylist", "*", "f", "v"}},
		{"XLEN", []string{"mylist"}},
	}
	for _, tc := range cases {
		t.Run(tc.cmd, func(t *testing.T) {
			reply, _ := run(s, tenant, db, tc.cmd, tc.args...)
			if reply != ErrMsgWrongType {
				t.Fatalf("%s 对 list 应返回 WRONGTYPE，实际 %q", tc.cmd, reply)
			}
		})
	}

	// 原始数据必须完好无损
	if typ, _ := run(s, tenant, db, "TYPE", "mylist"); typ != TypeList {
		t.Fatalf("类型被改写成了 %s", typ)
	}
	if n, _ := run(s, tenant, db, "LLEN", "mylist"); n != "1" {
		t.Fatalf("list 元素丢失，LLEN=%s", n)
	}
}

func TestEmptyCollectionReleasesTTLAndIndex(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "RPUSH", "q", "a")
	run(s, tenant, db, "EXPIRE", "q", "100")
	run(s, tenant, db, "LPOP", "q")

	tenant.mu.RLock()
	ttlLeft := len(db.ttlKeys)
	orderLeft := len(db.order)
	posLeft := len(db.entries)
	tenant.mu.RUnlock()

	if ttlLeft != 0 {
		t.Fatalf("集合被清空后 TTL 记录未回收，残留 %d 条", ttlLeft)
	}
	if orderLeft != 0 || posLeft != 0 {
		t.Fatalf("集合被清空后迭代索引未回收：order=%d orderPos=%d", orderLeft, posLeft)
	}

	all, _ := scanAll(t, s, tenant, db)
	if len(all) != 0 {
		t.Fatalf("SCAN 仍返回已消失的 key: %v", all)
	}
}

func TestKeyOrderIndexStaysConsistent(t *testing.T) {
	s, tenant, db := newTestServer(t)

	for i := 0; i < 200; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "v")
	}
	for i := 0; i < 200; i += 3 {
		run(s, tenant, db, "DEL", fmt.Sprintf("k:%d", i))
	}
	for i := 200; i < 260; i++ {
		run(s, tenant, db, "SET", fmt.Sprintf("k:%d", i), "v")
	}

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()

	if len(db.order) != len(db.entries) {
		t.Fatalf("索引与 keyspace 不同步: keys=%d order=%d orderPos=%d",
			len(db.entries), len(db.order), len(db.entries))
	}
	for pos, key := range db.order {
		e, ok := db.entries[key]
		if ok && int(e.pos) != pos {
			t.Fatalf("key %s 的反向索引错位：order 下标 %d，entry.pos %d", key, pos, e.pos)
		}
		if !ok {
			t.Fatalf("索引里存在 keyspace 中已不存在的 key: %s", key)
		}
	}
}
