package main

import "testing"

func TestMigrateRetryAndRace(t *testing.T) {
	f := isolated(t)
	must(t, f.src, "SET", "first", testValue)
	must(t, f.src, "SET", "second", testValue)
	src := source{kind: "qdis", call: f.src}
	opts := options{kind: "qdis", mode: "apply"}
	// 模拟写入成功、应答丢失。重跑必须按实际内容确认，不能只看本地计数。
	lostReply := func(args ...string) (reply, error) {
		v, err := f.dst(args...)
		if args[0] == "RESTORE" && err == nil {
			return reply{}, requestFailed
		}
		return v, err
	}
	r := newReport(opts)
	if err := migrate(src, lostReply, r); err != requestFailed || r.Written != 0 || must(t, f.dst, "DBSIZE").num != 1 {
		t.Fatalf("未正确处理不确定写入：%v %+v", err, r)
	}
	r = newReport(opts)
	if err := migrate(src, f.dst, r); err != nil || r.Matched != 1 || r.Written != 1 || r.Verified != 2 {
		t.Fatalf("重试未正确续传：%v %+v", err, r)
	}
	must(t, f.src, "SET", "third", testValue)
	race := func(args ...string) (reply, error) {
		if args[0] == "RESTORE" {
			must(t, f.dst, "SET", "third", "winner")
		}
		return f.dst(args...)
	}
	r = newReport(opts)
	if err := migrate(src, race, r); err == nil || r.Written != 0 || must(t, f.dst, "GET", "third").text != "winner" {
		t.Fatalf("竞争写入被覆盖：%v %+v", err, r)
	}
}

func TestMigrateRedisFieldTTL(t *testing.T) {
	f := isolated(t)
	must(t, f.src, "HSET", "hash", testKey, testValue)
	for _, tc := range []struct {
		name    string
		expires int64
		blocked bool
	}{
		{"persistent", -1, false},
		{"expired", -2, true},
		{"volatile", 2000000000000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := source{kind: "redis7", fieldTTL: true, call: func(args ...string) (reply, error) {
				if args[0] != "HPEXPIRETIME" {
					return f.src(args...)
				}
				if len(args) != 5 || args[1] != "hash" || args[2] != "FIELDS" || args[3] != "1" || args[4] != testKey {
					t.Fatal("字段过期命令参数错误")
				}
				return reply{kind: '*', list: []reply{{kind: ':', num: tc.expires}}}, nil
			}}
			r := newReport(options{kind: "redis7", mode: "check"})
			if err := migrate(src, nil, r); err != nil || (r.Issues["hash_field_ttl"] != 0) != tc.blocked {
				t.Fatalf("字段过期检查错误：%v %+v", err, r)
			}
		})
	}
}

func TestMigrateSourceDrift(t *testing.T) {
	f := isolated(t)
	must(t, f.src, "SET", testKey, testValue)
	reads := 0
	src := source{kind: "qdis", call: func(args ...string) (reply, error) {
		if args[0] == "DUMP" {
			reads++
			if reads == 2 {
				must(t, f.src, "SET", testKey, "changed")
			}
		}
		return f.src(args...)
	}}
	r := newReport(options{kind: "qdis", mode: "apply"})
	if err := migrate(src, f.dst, r); err != issue("source_changed") || must(t, f.dst, "DBSIZE").num != 0 {
		t.Fatalf("源变化未拦截：%v %+v", err, r)
	}
}
