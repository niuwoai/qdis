package redis

import (
	"strings"
	"testing"
	"time"
)

func TestSetNXProvidesMutualExclusion(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if reply, _ := run(s, tenant, db, "SET", "lock", "owner-a", "NX", "EX", "30"); reply != "OK" {
		t.Fatalf("首次加锁应成功，实际 %q", reply)
	}
	reply, isNull := run(s, tenant, db, "SET", "lock", "owner-b", "NX", "EX", "30")
	if !isNull || reply != "" {
		t.Fatalf("锁已被持有时 SET NX 必须返回 nil，实际 reply=%q isNull=%v", reply, isNull)
	}
	if got, _ := run(s, tenant, db, "GET", "lock"); got != "owner-a" {
		t.Fatalf("锁的持有者被覆盖了：%q", got)
	}
}

func TestSetXXOnlyUpdatesExistingKey(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if _, isNull := run(s, tenant, db, "SET", "absent", "v", "XX"); !isNull {
		t.Fatal("key 不存在时 SET XX 必须返回 nil")
	}
	run(s, tenant, db, "SET", "present", "v1")
	if reply, _ := run(s, tenant, db, "SET", "present", "v2", "XX"); reply != "OK" {
		t.Fatalf("key 存在时 SET XX 应成功，实际 %q", reply)
	}
	if got, _ := run(s, tenant, db, "GET", "present"); got != "v2" {
		t.Fatalf("SET XX 未写入新值：%q", got)
	}
}

func TestSetExpireOptions(t *testing.T) {
	s, tenant, db := newTestServer(t)

	cases := []struct {
		name    string
		args    []string
		wantTTL string
	}{
		{"EX 秒", []string{"k", "v", "EX", "100"}, "100"},
		{"PX 毫秒", []string{"k", "v", "PX", "100000"}, "100"},
		{"PXAT 绝对毫秒", []string{"k", "v", "PXAT", itoa(int(time.Now().Add(100 * time.Second).UnixMilli()))}, "100"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if reply, _ := run(s, tenant, db, "SET", tc.args...); reply != "OK" {
				t.Fatalf("SET 失败: %q", reply)
			}
			if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != tc.wantTTL {
				t.Fatalf("TTL 期望 %s，实际 %s", tc.wantTTL, ttl)
			}
		})
	}
}

func TestSetClearsTTLUnlessKeepTTL(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "k", "v", "EX", "100")

	run(s, tenant, db, "SET", "k", "v2", "KEEPTTL")
	// TTL 与 Redis 一致按毫秒四舍五入，刚设置的 100 秒读回就是 100
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "100" {
		t.Fatalf("KEEPTTL 应保留过期时间，实际 TTL=%s", ttl)
	}

	// 不带任何过期选项的 SET 会清除 TTL，这是 Redis 的默认行为
	run(s, tenant, db, "SET", "k", "v3")
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "-1" {
		t.Fatalf("普通 SET 应清除 TTL，实际 TTL=%s", ttl)
	}
}

func TestSetRejectsInvalidOptions(t *testing.T) {
	s, tenant, db := newTestServer(t)

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"NX 与 XX 互斥", []string{"k", "v", "NX", "XX"}, errMsgSyntax},
		{"未知选项", []string{"k", "v", "BOGUS"}, errMsgSyntax},
		{"EX 缺参数", []string{"k", "v", "EX"}, errMsgSyntax},
		{"EX 非整数", []string{"k", "v", "EX", "abc"}, errMsgNotInteger},
		{"EX 为零", []string{"k", "v", "EX", "0"}, "ERR invalid expire time in 'set' command"},
		{"EX 为负", []string{"k", "v", "EX", "-1"}, "ERR invalid expire time in 'set' command"},
		{"过期选项互斥", []string{"k", "v", "EX", "10", "PX", "10000"}, errMsgSyntax},
		{"KEEPTTL 与 EX 互斥", []string{"k", "v", "KEEPTTL", "EX", "10"}, errMsgSyntax},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if reply, _ := run(s, tenant, db, "SET", tc.args...); reply != tc.want {
				t.Fatalf("期望 %q，实际 %q", tc.want, reply)
			}
		})
	}
}

func TestSetNXCommand(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if reply, _ := run(s, tenant, db, "SETNX", "k", "first"); reply != "1" {
		t.Fatalf("SETNX 首次应返回 1，实际 %s", reply)
	}
	if reply, _ := run(s, tenant, db, "SETNX", "k", "second"); reply != "0" {
		t.Fatalf("SETNX 重复应返回 0，实际 %s", reply)
	}
	if got, _ := run(s, tenant, db, "GET", "k"); got != "first" {
		t.Fatalf("SETNX 不应覆盖已有值，实际 %q", got)
	}
}

func TestSetEXAndGetSet(t *testing.T) {
	s, tenant, db := newTestServer(t)

	if reply, _ := run(s, tenant, db, "SETEX", "k", "50", "v"); reply != "OK" {
		t.Fatalf("SETEX 失败: %q", reply)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "50" {
		t.Fatalf("SETEX 的 TTL 期望 50（Redis 按毫秒四舍五入），实际 %s", ttl)
	}
	if reply, _ := run(s, tenant, db, "SETEX", "k", "0", "v"); !strings.Contains(reply, "invalid expire time") {
		t.Fatalf("SETEX 0 应报错，实际 %q", reply)
	}

	if old, _ := run(s, tenant, db, "GETSET", "k", "new"); old != "v" {
		t.Fatalf("GETSET 应返回旧值 v，实际 %q", old)
	}
	if ttl, _ := run(s, tenant, db, "TTL", "k"); ttl != "-1" {
		t.Fatalf("GETSET 应清除 TTL，实际 %s", ttl)
	}
	if _, isNull := run(s, tenant, db, "GETSET", "brandnew", "x"); !isNull {
		t.Fatal("GETSET 对不存在的 key 应返回 nil")
	}
}

func TestNormalizeForAOFRewritesRelativeExpiry(t *testing.T) {
	before := time.Now().Add(30 * time.Second).UnixMilli()

	cmd, args := normalizeForAOF("SET", []string{"k", "v", "EX", "30", "NX"})
	after := time.Now().Add(30 * time.Second).UnixMilli()

	if cmd != "SET" || len(args) != 5 || args[2] != "PXAT" || args[4] != "NX" {
		t.Fatalf("SET EX 应被改写成 PXAT 形式，实际 %s %v", cmd, args)
	}
	assertWithin(t, args[3], before, after)

	cmd, args = normalizeForAOF("SETEX", []string{"k", "30", "v"})
	if cmd != "SET" || len(args) != 4 || args[1] != "v" || args[2] != "PXAT" {
		t.Fatalf("SETEX 应被改写成 SET ... PXAT，实际 %s %v", cmd, args)
	}
	assertWithin(t, args[3], before, time.Now().Add(30*time.Second).UnixMilli())

	// 无过期时间的命令保持原样
	if cmd, args := normalizeForAOF("SET", []string{"k", "v"}); cmd != "SET" || len(args) != 2 {
		t.Fatalf("无过期选项的 SET 不应被改写，实际 %s %v", cmd, args)
	}
}

func assertWithin(t *testing.T, got string, lo, hi int64) {
	t.Helper()
	var n int64
	for _, ch := range got {
		if ch < '0' || ch > '9' {
			t.Fatalf("时间戳不是数字: %q", got)
		}
		n = n*10 + int64(ch-'0')
	}
	if n < lo || n > hi {
		t.Fatalf("时间戳 %d 不在 [%d, %d] 区间", n, lo, hi)
	}
}
