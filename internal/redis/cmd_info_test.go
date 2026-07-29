package redis

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// parseInfo 把 INFO 输出解析成 map，顺带返回出现过的分节名。
func parseInfo(raw string) (map[string]string, []string) {
	fields := map[string]string{}
	var sections []string
	for _, line := range strings.Split(raw, "\r\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "# ") {
			sections = append(sections, strings.TrimPrefix(line, "# "))
			continue
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			fields[k] = v
		}
	}
	return fields, sections
}

func TestInfoReportsRealTenantState(t *testing.T) {
	m := newTxManager(t)
	tenant, _ := m.GetTenant("t")
	sess := newTxSession(t, m, "t")

	tenant.SetMemoryLimit(1 << 20)
	tenant.SetEvictionPolicy(EvictAllKeysLRU)
	sess.send("SET", "a", "1")
	sess.send("SET", "b", "2")
	sess.send("SET", "c", "3", "EX", "600")
	sess.send("SELECT", "3")
	sess.send("SET", "other", "x")
	sess.send("SELECT", "0")

	fields, sections := parseInfo(sess.send("INFO").last())

	for _, want := range []string{"Server", "Clients", "Memory", "Persistence", "Stats", "Replication", "Keyspace"} {
		found := false
		for _, s := range sections {
			if s == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("INFO 缺少分节 %s，实际 %v", want, sections)
		}
	}

	// 指标必须来自真实状态，不是占位值
	if fields["maxmemory"] != strconv.Itoa(1<<20) {
		t.Fatalf("maxmemory 应反映租户上限，实际 %q", fields["maxmemory"])
	}
	if fields["maxmemory_policy"] != "allkeys-lru" {
		t.Fatalf("maxmemory_policy 应反映实际策略，实际 %q", fields["maxmemory_policy"])
	}
	if used, _ := strconv.ParseInt(fields["used_memory"], 10, 64); used <= 0 {
		t.Fatalf("used_memory 应大于 0，实际 %q", fields["used_memory"])
	}
	if fields["used_memory_ratio"] == "" {
		t.Fatal("设了上限就应给出 used_memory_ratio，容量告警要用")
	}

	// Keyspace 只列非空库，且 expires 与真实 TTL 数一致
	if fields["db0"] != "keys=3,expires=1,avg_ttl=0" {
		t.Fatalf("db0 统计不符，实际 %q", fields["db0"])
	}
	if fields["db3"] != "keys=1,expires=0,avg_ttl=0" {
		t.Fatalf("db3 统计不符，实际 %q", fields["db3"])
	}
	if _, ok := fields["db1"]; ok {
		t.Fatal("空库不应出现在 Keyspace 中")
	}

	if fields["role"] != "master" {
		t.Fatalf("role 应为 master，实际 %q", fields["role"])
	}
	if fields["qps_limit"] == "" || fields["tps_limit"] == "" {
		t.Fatal("Stats 应含租户配额，便于监控判断是否接近限流")
	}
}

// TestInfoSeparatesExpiredFromEvicted 验证过期与淘汰分开统计。
// 混在一起会掩盖真正需要扩容的信号：过期是业务预期内的，淘汰不是。
func TestInfoSeparatesExpiredFromEvicted(t *testing.T) {
	m := newTxManager(t)
	tenant, _ := m.GetTenant("t")
	sess := newTxSession(t, m, "t")

	// 制造一次过期回收。注意：读命令**不会**触发回收——读路径只在读锁下
	// 判定过期并返回 nil，实际回收留给写命令的惰性过期与后台回收器
	//（这是刻意的设计，读路径不为回收去抢独占锁）。因此这里用写命令触发。
	sess.send("SET", "gone", "v", "PX", "1")
	time.Sleep(20 * time.Millisecond)
	sess.send("SET", "gone", "reborn")

	fields, _ := parseInfo(sess.send("INFO", "stats").last())
	if fields["expired_keys"] != "1" {
		t.Fatalf("expired_keys 应为 1，实际 %q", fields["expired_keys"])
	}
	if fields["evicted_keys"] != "0" {
		t.Fatalf("未触发淘汰时 evicted_keys 应为 0，实际 %q", fields["evicted_keys"])
	}

	// 制造淘汰：把上限压到极小后写入
	tenant.SetMemoryLimit(1024)
	tenant.SetEvictionPolicy(EvictAllKeysLRU)
	for i := 0; i < 60; i++ {
		sess.send("SET", "k"+strconv.Itoa(i), strings.Repeat("x", 64))
	}
	fields, _ = parseInfo(sess.send("INFO", "stats").last())
	if ev, _ := strconv.ParseInt(fields["evicted_keys"], 10, 64); ev == 0 {
		t.Fatal("配额压满后 evicted_keys 应大于 0")
	}
	if fields["expired_keys"] != "1" {
		t.Fatalf("淘汰不应计入 expired_keys，实际 %q", fields["expired_keys"])
	}
}

func TestInfoSectionFilter(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	_, sections := parseInfo(sess.send("INFO", "memory").last())
	if len(sections) != 1 || sections[0] != "Memory" {
		t.Fatalf("INFO memory 应只返回 Memory 分节，实际 %v", sections)
	}

	_, sections = parseInfo(sess.send("INFO", "MEMORY").last())
	if len(sections) != 1 {
		t.Fatalf("分节名应大小写不敏感，实际 %v", sections)
	}

	// 未知分节返回空而不是报错，与 Redis 一致
	if r := sess.send("INFO", "nosuchsection"); len(r.errs) != 0 {
		t.Fatalf("未知分节不应报错，实际 %v", r.errs)
	}
	if r := sess.send("INFO", "a", "b"); len(r.errs) == 0 {
		t.Fatal("多参数应报错")
	}
}
