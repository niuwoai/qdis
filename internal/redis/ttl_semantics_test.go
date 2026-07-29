package redis

import "testing"

// Redis 对 string 的写分两类，TTL 处置完全相反：
//
//	整值替换（SET / GETSET / MSET / BITOP）→ 清掉原有 TTL
//	原地改值（APPEND / SETRANGE / INCR* / SETBIT / PFADD / PFMERGE）→ 保留
//
// 这条区分曾经被写错过一次：所有 string 写都走同一个「顺手清 TTL」的入口，
// 于是 SETEX 出来的会话 key 被 APPEND 一下就永生了，且不报任何错。
// 期望值全部对着真实 Redis 7.2 实测过。
func TestStringWriteTTLSemantics(t *testing.T) {
	cases := []struct {
		name     string
		setup    []string // 建 key 的命令，执行前会被加上 100 秒 TTL
		cmd      []string
		keepsTTL bool
	}{
		{"APPEND", []string{"SET", "k", "abc"}, []string{"APPEND", "k", "xx"}, true},
		{"SETRANGE", []string{"SET", "k", "abc"}, []string{"SETRANGE", "k", "0", "y"}, true},
		{"INCR", []string{"SET", "k", "1"}, []string{"INCR", "k"}, true},
		{"INCRBYFLOAT", []string{"SET", "k", "1"}, []string{"INCRBYFLOAT", "k", "1.5"}, true},
		{"SETBIT", []string{"SETBIT", "k", "3", "1"}, []string{"SETBIT", "k", "5", "1"}, true},
		{"PFADD", []string{"PFADD", "k", "e1"}, []string{"PFADD", "k", "e2"}, true},
		{"PFMERGE", []string{"PFADD", "k", "e1"}, []string{"PFMERGE", "k", "k"}, true},

		{"SET", []string{"SET", "k", "abc"}, []string{"SET", "k", "v"}, false},
		{"GETSET", []string{"SET", "k", "abc"}, []string{"GETSET", "k", "v"}, false},
		{"BITOP", []string{"SET", "k", "abc"}, []string{"BITOP", "OR", "k", "k", "k"}, false},

		{"SET KEEPTTL", []string{"SET", "k", "abc"}, []string{"SET", "k", "v", "KEEPTTL"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, tenant, db := newTestServer(t)
			run(s, tenant, db, tc.setup[0], tc.setup[1:]...)
			run(s, tenant, db, "EXPIRE", "k", "100")
			if got := zrun(s, tenant, db, "TTL", "k").items[0]; got != "100" {
				t.Fatalf("前置条件不成立：TTL 应为 100，实际 %v", got)
			}

			run(s, tenant, db, tc.cmd[0], tc.cmd[1:]...)

			ttl := zrun(s, tenant, db, "TTL", "k").items[0]
			if tc.keepsTTL && ttl != "100" {
				t.Fatalf("%v 应保留 TTL，实际 TTL=%v", tc.cmd, ttl)
			}
			if !tc.keepsTTL && ttl != "-1" {
				t.Fatalf("%v 应清掉 TTL，实际 TTL=%v", tc.cmd, ttl)
			}
		})
	}
}

// 保留 TTL 的分支要把 TTL 那笔开销加回账上——写入函数按「含 TTL」整体退账，
// 少加回来的话，反复 APPEND 会让租户用量一路缩水，最终突破内存上限。
func TestPreserveTTLKeepsMemoryAccounting(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "k", "abc")
	run(s, tenant, db, "EXPIRE", "k", "100")

	tenant.mu.RLock()
	before := tenant.usedBytes
	tenant.mu.RUnlock()

	// 值长度不变的原地改写：用量应当纹丝不动
	for i := 0; i < 50; i++ {
		run(s, tenant, db, "SETRANGE", "k", "0", "z")
	}

	tenant.mu.RLock()
	after := tenant.usedBytes
	tenant.mu.RUnlock()

	if before != after {
		t.Fatalf("等长原地改写 50 次后用量应不变：改写前 %d，改写后 %d", before, after)
	}
}
