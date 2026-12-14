package redis

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"
)

// 通过命令路由和 RESP 记录连接验证分页，不启动监听器。
func scanPage(t *testing.T, s *Server, db *RedisDB, cmd, key, cursor string, options ...string) (string, []string) {
	t.Helper()
	args := []string{cursor}
	if cmd != "SCAN" {
		args = []string{key, cursor}
	}
	c := &txConn{}
	s.routeCommand(c, db.tenant, db, cmd, append(args, options...))
	if len(c.items) < 3 || c.items[0] != "*2" || c.items[2] != "*"+strconv.Itoa(len(c.items)-3) {
		t.Fatalf("%s 返回帧有误 %q", cmd, c.items)
	}
	next, err := strconv.ParseUint(c.items[1], 10, 64)
	prev, _ := strconv.ParseUint(cursor, 10, 64)
	if err != nil || (prev > 0 && next >= prev) {
		t.Fatalf("%s 游标未推进 %q -> %q", cmd, cursor, c.items[1])
	}
	return c.items[1], c.items[3:]
}

func TestScanAcrossTailFill(t *testing.T) {
	for _, removed := range [][]string{{"a"}, {"d"}, {"b", "c", "d"}} {
		t.Run(fmt.Sprint(removed), func(t *testing.T) {
			s, ts, db := newStorageFixture(t, StorageModeMemory)
			keys := []string{"a", "b", "c", "d"}
			for _, key := range keys {
				run(s, ts, db, "SET", key, "v")
			}
			cursor, seen := scanPage(t, s, db, "SCAN", "", "0", "COUNT", "2")
			if len(seen) != 2 || cursor == "0" {
				t.Fatalf("第一页 %v，游标 %s", seen, cursor)
			}
			run(s, ts, db, "DEL", removed...)
			for cursor != "0" {
				var page []string
				cursor, page = scanPage(t, s, db, "SCAN", "", cursor, "COUNT", "1")
				seen = append(seen, page...)
				run(s, ts, db, "SET", "added:"+cursor, "v")
			}
			for _, key := range keys {
				if !slices.Contains(removed, key) && !slices.Contains(seen, key) {
					t.Fatalf("遗漏持续存在的键 %q，收到 %v", key, seen)
				}
			}
		})
	}
}

func TestScanBoundedPages(t *testing.T) {
	const size = 4096
	s, ts, db := newStorageFixture(t, StorageModeMemory)
	ts.SetMemoryLimit(16 << 20)
	for i := 0; i < size; i++ {
		v := strconv.Itoa(i)
		run(s, ts, db, "SET", "k:"+v, v)
		run(s, ts, db, "HSET", "h", "k:"+v, v)
		run(s, ts, db, "SADD", "s", "k:"+v)
		run(s, ts, db, "ZADD", "z", v, "k:"+v)
	}
	before := ts.GetUsedBytes()
	for _, tc := range []struct {
		cmd, key     string
		width, total int
	}{
		{"SCAN", "", 1, size + 3}, {"HSCAN", "h", 2, size},
		{"SSCAN", "s", 1, size}, {"ZSCAN", "z", 2, size},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			next, empty := scanPage(t, s, db, tc.cmd, tc.key, "0", "maTch", "absent:*", "couNt", "10")
			if len(empty) != 0 || next != strconv.Itoa(tc.total-10) {
				t.Fatalf("空匹配页应只检查 10 项，游标 %q，结果 %v", next, empty)
			}
			next, first := scanPage(t, s, db, tc.cmd, tc.key, "0", "COUNT", "9223372036854775807")
			if len(first) != maxScanCount*tc.width || next == "0" {
				t.Fatalf("超大 COUNT 未受限，游标 %q，结果长度 %d", next, len(first))
			}
			seen := make(map[string]bool)
			cursor := "0"
			for {
				var page []string
				cursor, page = scanPage(t, s, db, tc.cmd, tc.key, cursor, "COUNT", "10", "MATCH", "k:[0-9]*")
				if len(page) > 10*tc.width || len(page)%tc.width != 0 {
					t.Fatalf("每页最多检查 10 项且值必须成对，实际长度 %d", len(page))
				}
				for i := 0; i < len(page); i += tc.width {
					if seen[page[i]] || (tc.width == 2 && page[i] != "k:"+page[i+1]) {
						t.Fatalf("静态分页重复或值错位 %q", page)
					}
					seen[page[i]] = true
				}
				if cursor == "0" {
					break
				}
			}
			if len(seen) != size {
				t.Fatalf("静态遍历覆盖 %d/%d", len(seen), size)
			}
		})
	}
	if ts.GetUsedBytes() != before {
		t.Fatal("扫描影响内存账目")
	}
}

func TestScanValidationAndVisibility(t *testing.T) {
	s, ts, db := newStorageFixture(t, StorageModeMemory)
	run(s, ts, db, "SET", "s", "v")
	for _, cmd := range []string{"SCAN", "HSCAN", "SSCAN", "ZSCAN"} {
		t.Run(cmd, func(t *testing.T) {
			for _, tc := range []struct {
				args []string
				want string
			}{
				{[]string{"-1"}, "ERR invalid cursor"},
				{[]string{""}, "ERR invalid cursor"},
				{[]string{"18446744073709551616"}, "ERR invalid cursor"},
				{[]string{"0", "MATCH"}, errMsgSyntax},
				{[]string{"0", "COUNT", "0"}, errMsgSyntax},
				{[]string{"0", "COUNT", "-1"}, errMsgSyntax},
				{[]string{"0", "COUNT", "abc"}, errMsgNotInteger},
				{[]string{"0", "COUNT", "9223372036854775808"}, errMsgNotInteger},
			} {
				args := tc.args
				if cmd != "SCAN" {
					args = append([]string{"absent"}, args...)
				}
				if got, _ := run(s, ts, db, cmd, args...); got != tc.want {
					t.Fatalf("%v 期望 %q，收到 %q", args, tc.want, got)
				}
			}
			if cmd == "SCAN" {
				if _, keys := scanPage(t, s, db, cmd, "", "0", "TyPe", "STRING"); !slices.Equal(keys, []string{"s"}) {
					t.Fatalf("TYPE 过滤结果 %q", keys)
				}
				return
			}
			if got, _ := run(s, ts, db, cmd, "absent", "0", "TYPE", "set"); got != errMsgSyntax {
				t.Fatalf("集合扫描不接受 TYPE，收到 %q", got)
			}
			if got, _ := run(s, ts, db, cmd, "s", "0"); got != ErrMsgWrongType {
				t.Fatalf("错误类型响应 %q", got)
			}
			if next, items := scanPage(t, s, db, cmd, "absent", "7"); next != "0" || len(items) != 0 {
				t.Fatalf("缺失键扫描结果 %q %v", next, items)
			}
		})
	}
	ts.mu.Lock()
	db.setTTLUnsafe("s", time.Unix(1, 0))
	ts.mu.Unlock()
	for _, cmd := range []string{"SCAN", "HSCAN", "SSCAN", "ZSCAN"} {
		if next, items := scanPage(t, s, db, cmd, "s", "0"); next != "0" || len(items) != 0 {
			t.Fatalf("%s 过期键扫描结果 %q %v", cmd, next, items)
		}
	}
}
