package redis

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// zreply 收集数组型响应，便于逐项断言
type zreply struct {
	replayConn
	items []string
	err   string
	null  bool
}

func (c *zreply) WriteError(msg string)       { c.err = msg }
func (c *zreply) WriteBulkString(bulk string) { c.items = append(c.items, bulk) }
func (c *zreply) WriteBulk(bulk []byte)       { c.items = append(c.items, string(bulk)) }
func (c *zreply) WriteString(str string)      { c.items = append(c.items, str) }
func (c *zreply) WriteInt(n int)              { c.items = append(c.items, strconv.Itoa(n)) }
func (c *zreply) WriteInt64(n int64)          { c.items = append(c.items, strconv.FormatInt(n, 10)) }
func (c *zreply) WriteNull()                  { c.null = true }

func zrun(s *Server, tenant *TenantStore, db *RedisDB, cmd string, args ...string) *zreply {
	c := &zreply{}
	s.routeCommand(c, tenant, db, cmd, args)
	return c
}

func TestSortedSetBasicOperations(t *testing.T) {
	z := NewSortedSet()

	if !z.Add("b", 2) || !z.Add("a", 1) || !z.Add("c", 3) {
		t.Fatal("首次写入应返回新增")
	}
	if z.Add("a", 1) {
		t.Fatal("同值重复写入不应算新增")
	}
	if z.Add("a", 10) {
		t.Fatal("改分值不算新增")
	}
	if z.Len() != 3 {
		t.Fatalf("成员数应为 3，实际 %d", z.Len())
	}

	if score, ok := z.Score("a"); !ok || score != 10 {
		t.Fatalf("a 的分值应为 10，实际 %v ok=%v", score, ok)
	}

	// 改分值后 a 应排到最后
	got := z.RangeByRank(0, 2, false)
	want := []string{"b", "c", "a"}
	for i, m := range got {
		if m.Member != want[i] {
			t.Fatalf("第 %d 名应为 %s，实际 %s", i, want[i], m.Member)
		}
	}

	if rank, ok := z.Rank("a", false); !ok || rank != 2 {
		t.Fatalf("a 的正序排名应为 2，实际 %d ok=%v", rank, ok)
	}
	if rank, ok := z.Rank("a", true); !ok || rank != 0 {
		t.Fatalf("a 的倒序排名应为 0，实际 %d ok=%v", rank, ok)
	}
	if _, ok := z.Rank("missing", false); ok {
		t.Fatal("不存在的成员不应有排名")
	}

	if !z.Remove("b") || z.Remove("b") {
		t.Fatal("Remove 应只在成员存在时返回 true")
	}
	if z.Len() != 2 {
		t.Fatalf("删除后成员数应为 2，实际 %d", z.Len())
	}
}

// TestSortedSetMatchesNaiveImplementation 用随机操作序列与「全量排序」的
// 朴素实现对拍，确保 btree 索引与 dict 始终一致。
func TestSortedSetMatchesNaiveImplementation(t *testing.T) {
	z := NewSortedSet()
	naive := map[string]float64{}
	rng := rand.New(rand.NewSource(20260728))

	sortedNaive := func() []ZMember {
		out := make([]ZMember, 0, len(naive))
		for m, sc := range naive {
			out = append(out, ZMember{Member: m, Score: sc})
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].Score != out[j].Score {
				return out[i].Score < out[j].Score
			}
			return out[i].Member < out[j].Member
		})
		return out
	}

	for step := 0; step < 4000; step++ {
		member := "m" + strconv.Itoa(rng.Intn(120))
		switch rng.Intn(3) {
		case 0, 1:
			// 故意让分值大量重复，压测「同分值按成员名排序」这条规则
			score := float64(rng.Intn(15))
			z.Add(member, score)
			naive[member] = score
		default:
			z.Remove(member)
			delete(naive, member)
		}

		if z.Len() != len(naive) {
			t.Fatalf("step %d: 成员数不符，btree=%d naive=%d", step, z.Len(), len(naive))
		}
	}

	want := sortedNaive()
	got := z.RangeByRank(0, z.Len()-1, false)
	if len(got) != len(want) {
		t.Fatalf("全量遍历长度不符：%d vs %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("第 %d 项不符：期望 %+v，实际 %+v", i, want[i], got[i])
		}
	}

	// 逐个校验排名
	for i, m := range want {
		rank, ok := z.Rank(m.Member, false)
		if !ok || rank != i {
			t.Fatalf("成员 %s 排名应为 %d，实际 %d ok=%v", m.Member, i, rank, ok)
		}
		rrank, ok := z.Rank(m.Member, true)
		if !ok || rrank != len(want)-1-i {
			t.Fatalf("成员 %s 倒序排名应为 %d，实际 %d", m.Member, len(want)-1-i, rrank)
		}
	}
}

func TestSortedSetRangeByScore(t *testing.T) {
	z := NewSortedSet()
	for i := 1; i <= 10; i++ {
		z.Add("m"+strconv.Itoa(i), float64(i))
	}

	bound := func(s string) scoreBound {
		b, ok := parseScoreBound(s)
		if !ok {
			t.Fatalf("解析边界 %q 失败", s)
		}
		return b
	}
	names := func(ms []ZMember) string {
		parts := make([]string, len(ms))
		for i, m := range ms {
			parts[i] = m.Member
		}
		return strings.Join(parts, ",")
	}

	cases := []struct {
		name     string
		min, max string
		offset   int
		count    int
		reverse  bool
		want     string
	}{
		{"闭区间", "3", "5", 0, -1, false, "m3,m4,m5"},
		{"左开区间", "(3", "5", 0, -1, false, "m4,m5"},
		{"右开区间", "3", "(5", 0, -1, false, "m3,m4"},
		{"负无穷到 3", "-inf", "3", 0, -1, false, "m1,m2,m3"},
		{"8 到正无穷", "8", "+inf", 0, -1, false, "m8,m9,m10"},
		{"全区间", "-inf", "+inf", 0, -1, false, "m1,m2,m3,m4,m5,m6,m7,m8,m9,m10"},
		{"LIMIT 偏移", "-inf", "+inf", 2, 3, false, "m3,m4,m5"},
		{"倒序", "3", "5", 0, -1, true, "m5,m4,m3"},
		{"倒序含正无穷", "8", "+inf", 0, -1, true, "m10,m9,m8"},
		{"空区间", "100", "200", 0, -1, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := names(z.RangeByScore(bound(tc.min), bound(tc.max), tc.offset, tc.count, tc.reverse))
			if got != tc.want {
				t.Fatalf("期望 %q，实际 %q", tc.want, got)
			}
		})
	}

	if n := z.CountInScoreRange(bound("3"), bound("5")); n != 3 {
		t.Fatalf("ZCOUNT [3,5] 应为 3，实际 %d", n)
	}
	if n := z.CountInScoreRange(bound("(3"), bound("5")); n != 2 {
		t.Fatalf("ZCOUNT (3,5] 应为 2，实际 %d", n)
	}
}

// TestSortedSetTiesOrderedByMember 同分值必须按成员名排序，这是 Redis 的规则，
// 也是排名与范围查询正确性的前提。
func TestSortedSetTiesOrderedByMember(t *testing.T) {
	z := NewSortedSet()
	for _, m := range []string{"delta", "alpha", "charlie", "bravo"} {
		z.Add(m, 1)
	}
	got := z.RangeByRank(0, 3, false)
	want := []string{"alpha", "bravo", "charlie", "delta"}
	for i := range want {
		if got[i].Member != want[i] {
			t.Fatalf("第 %d 名应为 %s，实际 %s", i, want[i], got[i].Member)
		}
	}
}

// 期望值全部对着真实 Redis 7.2 实测取得，不是照 Go 的 strconv 推断的。
// 此前这里断言 1234567890 应输出 "1.23456789e+09"——那是 Go 的 %g 行为，
// Redis 输出的是 "1234567890"。测试把错误的实现固化住了，直到 GEO 的
// 52 位 geohash 分值以科学计数法发给客户端才暴露出来。
func TestFormatScore(t *testing.T) {
	cases := map[float64]string{
		1:             "1",
		-2:            "-2",
		100:           "100",
		0:             "0",
		1234567890:    "1234567890",
		math.MaxInt32: "2147483647",
		// GEO 的分值就落在这个量级，必须是整数形态
		3479099956230698: "3479099956230698",
		// double2ll 的边界：±LLONG_MAX/2，超出就走浮点格式化
		4611686018427387904:  "4611686018427387904",
		-4611686018427387904: "-4611686018427387904",

		1.5:              "1.5",
		0.1:              "0.1",
		3.14159265358979: "3.14159265358979",
		// 定点与科学计数的分界恰好在 1e-6 / 1e-7 之间
		-0.000001: "-0.000001",
		1e-7:      "1e-7",
		1e100:     "1e+100",
		1e19:      "1e+19",

		math.Inf(1):  "inf",
		math.Inf(-1): "-inf",
	}
	for in, want := range cases {
		if got := formatScore(in); got != want {
			t.Fatalf("formatScore(%v) = %q，期望 %q", in, got, want)
		}
	}
	// 负零与正零同样输出 "0"
	if got := formatScore(math.Copysign(0, -1)); got != "0" {
		t.Fatalf("formatScore(-0) = %q，期望 \"0\"", got)
	}
}

func TestZSetCommands(t *testing.T) {
	s, tenant, db := newTestServer(t)

	zrun(s, tenant, db, "ZADD", "z", "1", "a", "2", "b", "3", "c")

	if r := zrun(s, tenant, db, "ZCARD", "z"); r.items[0] != "3" {
		t.Fatalf("ZCARD 应为 3，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZSCORE", "z", "b"); r.items[0] != "2" {
		t.Fatalf("ZSCORE b 应为 2，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZSCORE", "z", "missing"); !r.null {
		t.Fatal("ZSCORE 不存在的成员应返回 nil")
	}
	if r := zrun(s, tenant, db, "ZRANK", "z", "b"); r.items[0] != "1" {
		t.Fatalf("ZRANK b 应为 1，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZREVRANK", "z", "b"); r.items[0] != "1" {
		t.Fatalf("ZREVRANK b 应为 1，实际 %v", r.items)
	}

	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "-1"); strings.Join(r.items, ",") != "a,b,c" {
		t.Fatalf("ZRANGE 0 -1 应为 a,b,c，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "0"); strings.Join(r.items, ",") != "a" {
		t.Fatalf("ZRANGE 0 0 应为 a，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZREVRANGE", "z", "0", "-1"); strings.Join(r.items, ",") != "c,b,a" {
		t.Fatalf("ZREVRANGE 应为 c,b,a，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "-1", "REV"); strings.Join(r.items, ",") != "c,b,a" {
		t.Fatalf("ZRANGE REV 应为 c,b,a，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "-1", "WITHSCORES"); strings.Join(r.items, ",") != "a,1,b,2,c,3" {
		t.Fatalf("ZRANGE WITHSCORES 实际 %v", r.items)
	}

	if r := zrun(s, tenant, db, "ZRANGEBYSCORE", "z", "2", "+inf"); strings.Join(r.items, ",") != "b,c" {
		t.Fatalf("ZRANGEBYSCORE 实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZREVRANGEBYSCORE", "z", "+inf", "2"); strings.Join(r.items, ",") != "c,b" {
		t.Fatalf("ZREVRANGEBYSCORE 实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "1", "1"); strings.Join(r.items, ",") != "b" {
		t.Fatalf("ZRANGEBYSCORE LIMIT 实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZCOUNT", "z", "2", "3"); r.items[0] != "2" {
		t.Fatalf("ZCOUNT 应为 2，实际 %v", r.items)
	}

	if r := zrun(s, tenant, db, "ZINCRBY", "z", "5", "a"); r.items[0] != "6" {
		t.Fatalf("ZINCRBY 应返回 6，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "-1"); strings.Join(r.items, ",") != "b,c,a" {
		t.Fatalf("ZINCRBY 后次序应为 b,c,a，实际 %v", r.items)
	}

	if r := zrun(s, tenant, db, "ZREM", "z", "b", "missing"); r.items[0] != "1" {
		t.Fatalf("ZREM 应返回 1，实际 %v", r.items)
	}

	// 删空后 key 应消失
	zrun(s, tenant, db, "ZREM", "z", "a", "c")
	if typ, _ := run(s, tenant, db, "TYPE", "z"); typ != "none" {
		t.Fatalf("删空后 key 应不存在，TYPE=%s", typ)
	}
}

func TestZSetCommandErrors(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "str", "v")

	for _, tc := range []struct {
		cmd  string
		args []string
	}{
		{"ZADD", []string{"str", "1", "m"}},
		{"ZSCORE", []string{"str", "m"}},
		{"ZRANGE", []string{"str", "0", "-1"}},
		{"ZCARD", []string{"str"}},
		{"ZINCRBY", []string{"str", "1", "m"}},
	} {
		if r := zrun(s, tenant, db, tc.cmd, tc.args...); r.err != ErrMsgWrongType {
			t.Fatalf("%s 对 string 应返回 WRONGTYPE，实际 %q", tc.cmd, r.err)
		}
	}

	if r := zrun(s, tenant, db, "ZADD", "z", "notanumber", "m"); !strings.Contains(r.err, "not a valid float") {
		t.Fatalf("非法分值应报错，实际 %q", r.err)
	}
	// 分值非法时不应留下部分写入
	if r := zrun(s, tenant, db, "ZADD", "z2", "1", "ok", "bad", "m2"); r.err == "" {
		t.Fatal("其中一个分值非法时整条命令应失败")
	}
	if r := zrun(s, tenant, db, "ZCARD", "z2"); r.items[0] != "0" {
		t.Fatalf("失败的 ZADD 不应写入任何成员，实际 ZCARD=%v", r.items)
	}
	if r := zrun(s, tenant, db, "ZRANGEBYSCORE", "z", "bad", "1"); !strings.Contains(r.err, "not a float") {
		t.Fatalf("非法区间应报错，实际 %q", r.err)
	}
	if r := zrun(s, tenant, db, "ZRANGE", "z", "0", "-1", "BOGUS"); r.err != errMsgSyntax {
		t.Fatalf("未知选项应报语法错误，实际 %q", r.err)
	}
}

func TestZSetPersistenceRoundTrip(t *testing.T) {
	z := NewSortedSet()
	for i := 0; i < 50; i++ {
		z.Add(fmt.Sprintf("m%02d", i), float64(i%7))
	}

	restored := SortedSetFromMap(z.ToMap())
	if restored.Len() != z.Len() {
		t.Fatalf("还原后成员数不符：%d vs %d", restored.Len(), z.Len())
	}
	before := z.RangeByRank(0, z.Len()-1, false)
	after := restored.RangeByRank(0, restored.Len()-1, false)
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("第 %d 项还原后不符：%+v vs %+v", i, before[i], after[i])
		}
	}
}
