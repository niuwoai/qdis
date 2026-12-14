package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"qlite-redis/internal/redis"
)

const (
	testKey   = "private-key\x00\xff\r\n"
	testValue = "private-value\x00\x80\r\n"
	testGroup = "private-group\xff"
)

type fixture struct {
	src, dst command
	args     []string
	secret   string
}

// 只在临时目录中启动内存租户，并直接把内核分配的监听器交给 Serve。
func isolated(t *testing.T) fixture {
	t.Helper()
	tm := redis.NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(tm.Close)
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	password := hex.EncodeToString(raw[:])
	t.Setenv("QDIS_MIGRATE_SOURCE_PASSWORD", password)
	t.Setenv("QDIS_MIGRATE_TARGET_PASSWORD", password)
	const fixtureMemory = 16 << 20
	for _, name := range []string{"source-fixture", "target-fixture"} {
		if err := tm.CreateTenant(name, password, fixtureMemory, maxQPS, maxQPS); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	s := redis.NewServer(addr, tm)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Error(err)
		}
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	open := func(user string, db int) command {
		c, closeConn, err := connect(endpoint{addr: addr, user: user, password: password, db: db}, "test", maxQPS)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeConn() })
		return c
	}
	return fixture{
		src: open("source-fixture", 4), dst: open("target-fixture", 5), secret: password,
		args: []string{"-from", "qdis", "-source", addr, "-source-user", "source-fixture", "-source-db", "4",
			"-target", addr, "-target-user", "target-fixture", "-target-db", "5", "-qps", strconv.Itoa(maxQPS)},
	}
}

func must(t *testing.T, c command, args ...string) reply {
	t.Helper()
	v, err := c(args...)
	if err != nil {
		t.Fatalf("%s: %v", args[0], err)
	}
	return v
}

func (f fixture) cli(t *testing.T, want int, args ...string) report {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "results")
	argv := append([]string{"-report-dir", dir}, f.args...)
	var output bytes.Buffer
	if status := run(append(argv, args...), &output); status != want {
		t.Errorf("退出码 %d，预期 %d", status, want)
	}
	var result report
	for _, name := range []string{"report.json", "report.md"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if name == "report.json" {
			if err := json.Unmarshal(data, &result); err != nil {
				t.Fatal(err)
			}
		}
		if !bytes.Contains(data, []byte("HLL")) || !bytes.Contains(data, []byte("EVALSHA")) {
			t.Error("未披露人工确认事项")
		}
		output.Write(data)
	}
	for _, private := range []string{"private-", "127.0.0.1", "source-fixture", "target-fixture", f.secret} {
		if strings.Contains(output.String(), private) {
			t.Fatal("报告或输出含有敏感数据")
		}
	}
	return result
}

func populate(t *testing.T, src command) int64 {
	t.Helper()
	expiry := time.Now().Add(time.Hour).UnixMilli()
	must(t, src, "SET", testKey, testValue)
	must(t, src, "PEXPIREAT", testKey, strconv.FormatInt(expiry, 10))
	must(t, src, "SET", "empty", "")
	must(t, src, "RPUSH", "list", testValue, "", testKey, testValue)
	must(t, src, "SADD", "set", testValue, "", "\x00", "\xff")
	must(t, src, "HSET", "hash", testKey, testValue, "", "")
	must(t, src, "ZADD", "zset", "1.2345678901234567", testKey, "-1.125", testValue)
	must(t, src, "XADD", "stream", "1-0", testKey, testValue, testKey, "")
	must(t, src, "XADD", "stream", "3-0", testValue, testKey)
	must(t, src, "XDEL", "stream", "3-0")
	must(t, src, "XADD", "emptystream", "1-0", testKey, "")
	must(t, src, "XDEL", "emptystream", "1-0")
	return expiry
}

func TestMigrateNativeCLI(t *testing.T) {
	f := isolated(t)
	expiry := populate(t, f.src)
	must(t, f.src, "XGROUP", "CREATE", "stream", testGroup, "0-0")
	must(t, f.src, "XREADGROUP", "GROUP", testGroup, testKey, "STREAMS", "stream", ">")
	must(t, f.src, "PFADD", "hll", testValue)
	const total = 9
	r := f.cli(t, 0)
	if r.Status != "ready" || r.Scanned != total || r.Missing != total || r.TTL != 1 || r.Binary < 6 || r.HLL != 1 || r.Pending != 1 || r.Groups != 1 {
		t.Fatalf("预检统计错误：%+v", r)
	}
	if must(t, f.dst, "DBSIZE").num != 0 || f.cli(t, 1, "-mode", "verify").Issues["target_missing"] != total {
		t.Fatal("检查应只读，缺失时校验必须失败")
	}
	r = f.cli(t, 0, "-mode", "apply", "-ack-limits")
	if r.Written != total || r.Verified != total || r.Status != "verified" {
		t.Fatalf("写入统计错误：%+v", r)
	}
	if must(t, f.dst, "GET", testKey).text != testValue || must(t, f.dst, "PEXPIRETIME", testKey).num != expiry {
		t.Fatal("二进制或绝对 TTL 不一致")
	}
	if must(t, f.dst, "DUMP", "stream").text != must(t, f.src, "DUMP", "stream").text || must(t, f.dst, "XPENDING", "stream", testGroup).list[0].num != 1 {
		t.Fatal("消费组或待确认列表不一致")
	}
	if r = f.cli(t, 0, "-mode", "apply", "-ack-limits"); r.Written != 0 || r.Matched != total || r.Verified != total {
		t.Fatalf("重复执行不幂等：%+v", r)
	}
	if r = f.cli(t, 0, "-mode", "verify"); r.Verified != total || r.Written != 0 {
		t.Fatalf("只读校验失败：%+v", r)
	}
	must(t, f.dst, "PERSIST", testKey)
	must(t, f.dst, "SET", "empty", testValue)
	must(t, f.src, "SET", "not-yet-written", testValue)
	r = f.cli(t, 1, "-mode", "apply", "-ack-limits")
	if r.Issues["target_ttl_conflict"] != 1 || r.Issues["target_value_conflict"] != 1 || r.Written != 0 ||
		must(t, f.dst, "GET", "empty").text != testValue || must(t, f.dst, "DBSIZE").num != total {
		t.Fatalf("冲突未阻断整批：%+v", r)
	}
}

// Redis 7 的读取命令以本地兼容实例提供 RESP2 回复；禁用源 DUMP，确保真实走类型转换。
func TestMigrateTypedRedisToQDis(t *testing.T) {
	f := isolated(t)
	expiry := populate(t, f.src)
	src := source{kind: "redis7", call: func(args ...string) (reply, error) {
		if args[0] == "DUMP" || args[0] == "RESTORE" {
			t.Fatal("跨产品禁止使用源 DUMP 或写源")
		}
		return f.src(args...)
	}}
	r := newReport(options{mode: "apply", kind: "redis7"})
	if err := migrate(src, f.dst, r); err != nil || r.Verified != 8 || r.Written != 8 {
		t.Fatalf("按类型导入：%v %+v", err, r)
	}
	for _, key := range []string{testKey, "empty", "list", "set", "hash", "zset", "stream", "emptystream"} {
		if must(t, f.src, "DUMP", key).text != must(t, f.dst, "DUMP", key).text {
			t.Fatal("类型转换改变了值或元数据")
		}
	}
	if must(t, f.dst, "PEXPIRETIME", testKey).num != expiry {
		t.Fatal("过期时刻发生漂移")
	}
	must(t, f.src, "SET", "new", "new")
	must(t, f.src, "XGROUP", "CREATE", "stream", testGroup, "0-0")
	must(t, f.src, "XREADGROUP", "GROUP", testGroup, testKey, "STREAMS", "stream", ">")
	must(t, f.src, "SET", "hll", "HYLL"+testValue)
	r = newReport(options{mode: "apply", kind: "redis7"})
	if err := migrate(src, f.dst, r); err != nil || r.Groups != 1 || r.Pending != 1 || r.HLL != 1 || r.Issues["redis_stream_groups"] != 1 ||
		r.Issues["redis_hll_or_magic_collision"] != 1 || r.Status != "blocked" || must(t, f.dst, "DBSIZE").num != 8 {
		t.Fatalf("跨产品组、PEL、HLL 应阻断：%v %+v", err, r)
	}
}

func TestMigrateGuards(t *testing.T) {
	for _, addr := range []string{"", "localhost:6379", "192.0.2.1:6379", "127.0.0.1:0", "[::]:1", "127.0.0.1:abc"} {
		if local(addr) {
			t.Fatal("接受了非显式回环地址")
		}
	}
	args := []string{"-source", "127.0.0.1:1", "-from", "redis7", "-report-dir", t.TempDir()}
	for _, extra := range [][]string{{"-mode", "invalid"}, {"-mode", "apply", "-ack-limits"}, {"-target", "[::1]:1", "-target-user", "t", "-mode", "apply"}, {"-mode", "verify"}} {
		if _, err := parse(append(args, extra...)); err == nil {
			t.Fatal("危险参数未拦截")
		}
	}
	var output bytes.Buffer
	if run(args, &output) != 2 || run(append(args, "-password", testValue), &output) != 2 || strings.Contains(output.String(), "private-") {
		t.Fatal("应拒绝覆盖目录，且不得复述参数")
	}
	for _, raw := range []string{"-ERR private-key\r\n", "$-3\r\n", "*500001\r\n", "$33554433\r\n", "$1\r\naXX", "$3\r\nab"} {
		b := budget{bytes: maxBytes, elements: maxElements}
		_, err := b.read(bufio.NewReader(strings.NewReader(raw)), 0)
		if err == nil || strings.Contains(code(err), "private-") {
			t.Fatal("无效或敏感帧未拒绝或未脱敏")
		}
	}
	info := command(func(...string) (reply, error) {
		return reply{kind: '$', text: "redis_version:7.4.1\r\nredis_mode:standalone\r\n"}, nil
	})
	if supported, err := identify(info, "redis7", false); err != nil || !supported {
		t.Fatal("未识别 Redis 7.4 字段过期能力")
	}
	if _, err := identify(info, "qdis", true); err == nil {
		t.Fatal("目标不允许 Redis")
	}
	if code(errors.New("private-key")) != "unexpected_failure" {
		t.Fatal("未知错误应脱敏")
	}
}
