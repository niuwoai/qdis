package redis

import (
	"fmt"
	"math"
	"strconv"
	"testing"
)

func TestSetBitGetBit(t *testing.T) {
	s, tenant, db := newTestServer(t)

	// 首次置位：返回旧值 0，串按需扩展
	if r := zrun(s, tenant, db, "SETBIT", "bm", "7", "1"); r.items[0] != "0" {
		t.Fatalf("首次 SETBIT 应返回旧值 0，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "GETBIT", "bm", "7"); r.items[0] != "1" {
		t.Fatalf("GETBIT 应为 1，实际 %v", r.items)
	}
	// 位图就是 string：SETBIT 的结果 GET 能读到
	if v, _ := run(s, tenant, db, "GET", "bm"); v != "\x01" {
		t.Fatalf("bit 7 置位后串应为 0x01，实际 %q", v)
	}

	// 重复置同一位：返回旧值 1（这条走的是不复制的快路径）
	if r := zrun(s, tenant, db, "SETBIT", "bm", "7", "1"); r.items[0] != "1" {
		t.Fatalf("重复置位应返回旧值 1，实际 %v", r.items)
	}
	// 清位
	if r := zrun(s, tenant, db, "SETBIT", "bm", "7", "0"); r.items[0] != "1" {
		t.Fatalf("清位应返回旧值 1，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "GETBIT", "bm", "7"); r.items[0] != "0" {
		t.Fatalf("清位后应为 0，实际 %v", r.items)
	}

	// 越界读返回 0 而非报错
	if r := zrun(s, tenant, db, "GETBIT", "bm", "99999"); r.items[0] != "0" {
		t.Fatalf("越界 GETBIT 应为 0，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "GETBIT", "nosuch", "0"); r.items[0] != "0" {
		t.Fatalf("不存在的 key GETBIT 应为 0，实际 %v", r.items)
	}

	// 反向兼容：SET 写入的普通串也能按位读
	run(s, tenant, db, "SET", "str", "\xff")
	if r := zrun(s, tenant, db, "GETBIT", "str", "0"); r.items[0] != "1" {
		t.Fatalf("普通串的 bit 0 应为 1，实际 %v", r.items)
	}
}

func TestSetBitErrors(t *testing.T) {
	s, tenant, db := newTestServer(t)
	zrun(s, tenant, db, "RPUSH", "L", "x")

	for _, tc := range []struct {
		name, want string
		args       []string
	}{
		{"负偏移", "bit offset", []string{"bm", "-1", "1"}},
		{"偏移非数字", "bit offset", []string{"bm", "abc", "1"}},
		{"值非 0/1", "bit is not", []string{"bm", "0", "2"}},
		{"类型不符", ErrMsgWrongType, []string{"L", "0", "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := zrun(s, tenant, db, "SETBIT", tc.args...)
			if r.err == "" || (tc.want != ErrMsgWrongType && !contains(r.err, tc.want)) {
				t.Fatalf("应报错含 %q，实际 %q", tc.want, r.err)
			}
		})
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestBitCount(t *testing.T) {
	s, tenant, db := newTestServer(t)
	// "foobar" 的位计数是 26，这是 Redis 文档里的样例
	run(s, tenant, db, "SET", "k", "foobar")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"全串", []string{"k"}, "26"},
		{"字节区间 0-0", []string{"k", "0", "0"}, "4"},
		{"字节区间 1-1", []string{"k", "1", "1"}, "6"},
		{"负数下标", []string{"k", "-2", "-1"}, "7"}, // 'a'=3 + 'r'=4
		{"BIT 区间", []string{"k", "5", "30", "BIT"}, "17"},
		{"空区间", []string{"k", "3", "1"}, "0"},
		{"不存在的 key", []string{"nosuch"}, "0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if r := zrun(s, tenant, db, "BITCOUNT", tc.args...); r.items[0] != tc.want {
				t.Fatalf("期望 %s，实际 %v（err=%q）", tc.want, r.items, r.err)
			}
		})
	}
}

func TestBitPos(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "k", "\x00\xff\xf0")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"首个 1", []string{"k", "1"}, "8"},
		{"首个 0", []string{"k", "0"}, "0"},
		{"从第 2 字节找 1", []string{"k", "1", "2"}, "16"},
		{"限定区间找 1", []string{"k", "1", "0", "0"}, "-1"},
		{"BIT 区间找 1", []string{"k", "1", "2", "-1", "BIT"}, "8"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if r := zrun(s, tenant, db, "BITPOS", tc.args...); r.items[0] != tc.want {
				t.Fatalf("期望 %s，实际 %v（err=%q）", tc.want, r.items, r.err)
			}
		})
	}

	// 全 1 的串找 0：未给 end 时串尾之后视作有 0（Redis 的微妙约定）
	run(s, tenant, db, "SET", "ones", "\xff\xff")
	if r := zrun(s, tenant, db, "BITPOS", "ones", "0"); r.items[0] != "16" {
		t.Fatalf("全 1 串找 0（不限 end）应返回串长，实际 %v", r.items)
	}
	// 限定了 end 就不再外推
	if r := zrun(s, tenant, db, "BITPOS", "ones", "0", "0", "-1"); r.items[0] != "-1" {
		t.Fatalf("限定 end 后应返回 -1，实际 %v", r.items)
	}
}

func TestBitOp(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "a", "\xf0\x0f")
	run(s, tenant, db, "SET", "b", "\xff\x00")

	check := func(op, dst string, srcs []string, wantLen string, wantVal string) {
		t.Helper()
		args := append([]string{op, dst}, srcs...)
		if r := zrun(s, tenant, db, "BITOP", args...); r.items[0] != wantLen {
			t.Fatalf("%s 应返回长度 %s，实际 %v（err=%q）", op, wantLen, r.items, r.err)
		}
		if v, _ := run(s, tenant, db, "GET", dst); v != wantVal {
			t.Fatalf("%s 结果应为 %q，实际 %q", op, wantVal, v)
		}
	}
	check("AND", "d1", []string{"a", "b"}, "2", "\xf0\x00")
	check("OR", "d2", []string{"a", "b"}, "2", "\xff\x0f")
	check("XOR", "d3", []string{"a", "b"}, "2", "\x0f\x0f")
	check("NOT", "d4", []string{"a"}, "2", "\x0f\xf0")

	// 长度不等时短的一方尾部补 0
	run(s, tenant, db, "SET", "short", "\xff")
	check("OR", "d5", []string{"short", "a"}, "2", "\xff\x0f")

	// 全部源为空：目标被删除
	run(s, tenant, db, "SET", "d6", "leftover")
	if r := zrun(s, tenant, db, "BITOP", "AND", "d6", "nosuch1", "nosuch2"); r.items[0] != "0" {
		t.Fatalf("空源应返回 0，实际 %v", r.items)
	}
	if typ, _ := run(s, tenant, db, "TYPE", "d6"); typ != "none" {
		t.Fatalf("空结果应删除目标，TYPE=%s", typ)
	}

	if r := zrun(s, tenant, db, "BITOP", "NOT", "d7", "a", "b"); r.err == "" {
		t.Fatal("BITOP NOT 只接受一个源，应报错")
	}
	if r := zrun(s, tenant, db, "BITOP", "NOSUCHOP", "d8", "a"); r.err == "" {
		t.Fatal("未知操作符应报错")
	}
}

// TestHLLAccuracy 验证基数估算的精度。HLL 的标准误差约 0.81%，
// 这里放宽到 5% —— 超出这个范围说明实现有结构性错误，而不是抽样波动。
func TestHLLAccuracy(t *testing.T) {
	s, tenant, db := newTestServer(t)

	for _, n := range []int{100, 1000, 50000} {
		key := "hll" + strconv.Itoa(n)
		for i := 0; i < n; i++ {
			zrun(s, tenant, db, "PFADD", key, fmt.Sprintf("element-%d-%d", n, i))
		}
		r := zrun(s, tenant, db, "PFCOUNT", key)
		got, _ := strconv.ParseFloat(r.items[0], 64)
		errRate := math.Abs(got-float64(n)) / float64(n)
		if errRate > 0.05 {
			t.Fatalf("基数 %d 的估算为 %.0f，误差 %.2f%% 超出 5%%", n, got, errRate*100)
		}
		t.Logf("基数 %6d → 估算 %6.0f（误差 %.2f%%）", n, got, errRate*100)
	}
}

func TestHLLSemantics(t *testing.T) {
	s, tenant, db := newTestServer(t)

	// 首次添加返回 1（估算值可能变化）
	if r := zrun(s, tenant, db, "PFADD", "h", "a", "b", "c"); r.items[0] != "1" {
		t.Fatalf("首次 PFADD 应返回 1，实际 %v", r.items)
	}
	// 重复添加相同元素返回 0——寄存器没被抬高，走的是不复制的快路径
	if r := zrun(s, tenant, db, "PFADD", "h", "a", "b", "c"); r.items[0] != "0" {
		t.Fatalf("重复元素应返回 0，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "PFCOUNT", "h"); r.items[0] != "3" {
		t.Fatalf("三个元素应估算为 3，实际 %v", r.items)
	}
	// 不存在的 key 计数为 0
	if r := zrun(s, tenant, db, "PFCOUNT", "nosuch"); r.items[0] != "0" {
		t.Fatalf("不存在的 key 应为 0，实际 %v", r.items)
	}

	// 多 key 计数 = 并集
	zrun(s, tenant, db, "PFADD", "h2", "c", "d", "e")
	if r := zrun(s, tenant, db, "PFCOUNT", "h", "h2"); r.items[0] != "5" {
		t.Fatalf("并集应为 5（a,b,c,d,e），实际 %v", r.items)
	}

	// PFMERGE 的结果与多 key PFCOUNT 一致
	zrun(s, tenant, db, "PFMERGE", "merged", "h", "h2")
	if r := zrun(s, tenant, db, "PFCOUNT", "merged"); r.items[0] != "5" {
		t.Fatalf("PFMERGE 后应为 5，实际 %v", r.items)
	}
	// 合并进已有目标时不丢原有基数
	zrun(s, tenant, db, "PFADD", "dst", "x", "y")
	zrun(s, tenant, db, "PFMERGE", "dst", "h")
	if r := zrun(s, tenant, db, "PFCOUNT", "dst"); r.items[0] != "5" {
		t.Fatalf("合并应保留目标原有基数（x,y,a,b,c=5），实际 %v", r.items)
	}
}

func TestHLLRejectsNonHLLString(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "plain", "not-a-hll")

	for _, cmd := range [][]string{
		{"PFADD", "plain", "x"},
		{"PFCOUNT", "plain"},
		{"PFMERGE", "dst", "plain"},
	} {
		r := zrun(s, tenant, db, cmd[0], cmd[1:]...)
		if r.err != errNotHLL {
			t.Fatalf("%s 对普通串应报 %q，实际 %q", cmd[0], errNotHLL, r.err)
		}
	}

	// 类型完全不符时报标准 WRONGTYPE
	zrun(s, tenant, db, "RPUSH", "L", "x")
	if r := zrun(s, tenant, db, "PFADD", "L", "x"); r.err != ErrMsgWrongType {
		t.Fatalf("对 list 应报 WRONGTYPE，实际 %q", r.err)
	}
}
