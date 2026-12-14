package redis

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

func discoverySession(t *testing.T) *txSession {
	t.Helper()
	manager := NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(manager.Close)
	if err := manager.CreateTenant("discovery", "", 1<<24, 1<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
	return newTxSession(t, manager, "discovery")
}

// txConn 保留容器头。按协议消费一帧，检查嵌套容器都没有少写或多写。
func consumeDiscoveryReply(t *testing.T, items []string) []string {
	t.Helper()
	if len(items) == 0 {
		t.Fatal("命令元信息响应提前结束")
	}
	first, items := items[0], items[1:]
	if first == "" || !strings.ContainsAny(first[:1], "*%~") {
		return items
	}
	n, err := strconv.Atoi(first[1:])
	if err != nil || n < 0 {
		t.Fatalf("意外的容器头 %q", first)
	}
	if first[0] == '%' {
		n *= 2
	}
	for range n {
		items = consumeDiscoveryReply(t, items)
	}
	return items
}

func TestCommandDiscoveryListAndHelp(t *testing.T) {
	sess := discoverySession(t)
	for _, tc := range []struct {
		args         []string
		want, absent string
	}{
		{nil, "command|getkeysandflags", "config|set"},
		{[]string{"filterby", "pattern", "MSe[T]*"}, "msetnx", "mget"},
		{[]string{"FILTERBY", "PATTERN", "command|*"}, "command|docs", "command"},
		{[]string{"FILTERBY", "ACLCAT", "@read"}, "get", "set"},
		{[]string{"FILTERBY", "ACLCAT", "WRITE"}, "xreadgroup", "xread"},
		{[]string{"FILTERBY", "ACLCAT", "sortedset"}, "zrank", "sadd"},
		{[]string{"FILTERBY", "ACLCAT", "blocking"}, "blmpop", "lmpop"},
		{[]string{"FILTERBY", "MODULE", "anything"}, "*0", "get"},
		{[]string{"FILTERBY", "ACLCAT", "unknown"}, "*0", "get"},
	} {
		got := sess.send(append([]string{"COMMAND", "LIST"}, tc.args...)...).items
		if !slices.Contains(got, tc.want) || slices.Contains(got, tc.absent) {
			t.Errorf("LIST %v 返回 %v", tc.args, got)
		}
	}
	help := strings.Join(sess.send("COMMAND", "HELP").items, " ")
	for _, word := range []string{"COUNT", "INFO", "GETKEYS", "GETKEYSANDFLAGS", "FILTERBY", "DOCS", "LIST"} {
		if !strings.Contains(help, word) {
			t.Errorf("HELP 未提及 %s", word)
		}
	}
}

func TestCommandDiscoveryGetKeys(t *testing.T) {
	sess := discoverySession(t)
	for _, tc := range []struct {
		args string
		keys string
	}{
		{"MSETNX a 1 b 2", "a b"},
		{"MGET a b a", "a b a"},
		{"COPY src dst DB 3 REPLACE", "src dst"},
		{"EVAL script 0 arg", ""},
		{"EVALSHA_RO digest 2 a b other", "a b"},
		{"XREAD COUNT 5 BLOCK 10 streams s t 0 $", "s t"},
		{"XREADGROUP GROUP STREAMS STREAMS BLOCK 0 NOACK STREAMS a b > >", "a b"},
		{"XGROUP CREATE s g 0", "s"},
		{"XINFO GROUPS s", "s"},
		{"OBJECT encoding z", "z"},
		{"SORT src GET STORE BY store STORE dst", "src dst"},
		{"SORT_RO src BY other_*", "src"},
		{"ZUNIONSTORE dst 2 a b WEIGHTS 1 2", "dst a b"},
		{"SINTERCARD 2 a b LIMIT 5", "a b"},
		{"SDIFFSTORE dst a b", "dst a b"},
		{"ZRANGESTORE dst src 0 -1", "dst src"},
		{"GEORADIUSBYMEMBER src STORE 100 m STOREDIST dst", "src dst"},
		{"GEORADIUS src 10 20 1 km STORE dst", "src dst"},
		{"BITOP AND dst a b", "dst a b"},
		{"PFMERGE dst", "dst"},
		{"LMPOP 2 a b RIGHT COUNT 3", "a b"},
		{"BLMPOP 0 1 list LEFT", "list"},
		{"ZMPOP 1 set MIN", "set"},
		{"BZMPOP 0 2 z y MAX COUNT 3", "z y"},
		{"BLPOP a b 0", "a b"},
		{"BZPOPMIN a b 0", "a b"},
		{"BLMOVE a b LEFT RIGHT 0", "a b"},
	} {
		r := sess.send(append([]string{"COMMAND", "GETKEYS"}, strings.Fields(tc.args)...)...)
		keys := strings.Fields(tc.keys)
		want := append([]string{"*" + strconv.Itoa(len(keys))}, keys...)
		if !slices.Equal(r.items, want) {
			t.Errorf("GETKEYS %q = %q，期望 %q", tc.args, r.items, want)
		}
	}
	if got := sess.send("COMMAND", "GETKEYS", "mSeT", "a", "v", "a", "x", "", "y", "\x00\xff", "").items; !slices.Equal(got, []string{"*4", "a", "a", "", "\x00\xff"}) {
		t.Errorf("MSET 重复、空串和二进制键错位 %q", got)
	}
}

func TestCommandDiscoveryAccess(t *testing.T) {
	sess := discoverySession(t)
	for _, tc := range []struct{ args, want string }{
		{"GET k", "*1 *2 k *2 RO access"},
		{"SET k GET", "*1 *2 k *2 OW update"},
		{"SET k value GET", "*1 *2 k *3 RW access update"},
		{"COPY src dst DB 1 REPLACE", "*2 *2 src *2 RO access *2 dst *2 OW update"},
		{"ZINTERSTORE dst 2 a b", "*3 *2 dst *2 OW update *2 a *2 RO access *2 b *2 RO access"},
		{"XREADGROUP GROUP g c STREAMS s >", "*1 *2 s *3 RW access update"},
		{"BZMPOP 0 1 z MAX", "*1 *2 z *3 RW access delete"},
		{"EVAL_RO script 1 k", "*1 *2 k *2 RO access"},
	} {
		r := sess.send(append([]string{"COMMAND", "GETKEYSANDFLAGS"}, strings.Fields(tc.args)...)...)
		if !slices.Equal(r.items, strings.Fields(tc.want)) {
			t.Errorf("GETKEYSANDFLAGS %s = %v，期望 %s", tc.args, r.items, tc.want)
		}
	}
	sess.send("HELLO", "3")
	r := sess.send("COMMAND", "GETKEYSANDFLAGS", "SORT", "src", "STORE", "")
	if !slices.Equal(r.items, []string{"*2", "*2", "src", "~2", "RO", "access", "*2", "", "~2", "OW", "update"}) {
		t.Fatalf("RESP3 SORT 的空目标键或标记错误 %v", r.items)
	}
	if got := sess.send("DBSIZE").last(); got != "0" {
		t.Fatalf("内省执行了目标写命令，DBSIZE = %q", got)
	}
	if keys := commandTable["SORT"].affectedKeys([]string{"src", "STORE", "dst"}); !slices.Equal(keys, []string{"dst"}) {
		t.Fatalf("内省键混入 WATCH 写入集合 %v", keys)
	}
}

func TestCommandDiscoveryStoreKeys(t *testing.T) {
	for _, tc := range []struct{ cmd, args, accessed, changed string }{
		{"SUNIONSTORE", "dst a b", "dst a b", "dst"},
		{"ZUNIONSTORE", "dst 2 a b", "dst a b", "dst"},
		{"GEOSEARCHSTORE", "dst src FROMMEMBER p BYRADIUS 1 km", "dst src", "dst"},
		{"GEORADIUSBYMEMBER", "src STORE 1 km", "src", ""},
		{"GEORADIUSBYMEMBER", "src STORE 1 km STOREDIST dst", "src dst", "dst"},
		{"GEORADIUS", "src 12 45 1 km STORE dst", "src dst", "dst"},
	} {
		args := strings.Fields(tc.args)
		spec := commandTable[tc.cmd]
		if !slices.Equal(spec.accessedKeys(args), strings.Fields(tc.accessed)) || !slices.Equal(spec.affectedKeys(args), strings.Fields(tc.changed)) || spec.isWriteWith(args) != (tc.changed != "") {
			t.Errorf("%s %s 的访问、写入或 WATCH 范围不符", tc.cmd, tc.args)
		}
	}
}

func TestCommandDiscoveryErrors(t *testing.T) {
	sess := discoverySession(t)
	const invalid = "ERR Invalid arguments specified for command"
	for _, tc := range []struct{ args, msg string }{
		{"COUNT x", errWrongArgs("command|count")},
		{"HELP x", errWrongArgs("command|help")},
		{"GETKEYS", errWrongArgs("command|getkeys")},
		{"GETKEYSANDFLAGS", errWrongArgs("command|getkeysandflags")},
		{"LIST foo", errMsgSyntax},
		{"LIST FILTERBY foo bar", errMsgSyntax},
		{"LIST FILTERBY PATTERN", errMsgSyntax},
		{"GETKEYS UNKNOWN", "ERR Invalid command specified"},
		{"GETKEYS PING", "ERR The command has no key arguments"},
		{"GETKEYS XINFO HELP", "ERR The command has no key arguments"},
		{"GETKEYS GET k other", "ERR Invalid number of arguments specified for command"},
		{"GETKEYS MSET k v other", invalid},
		{"GETKEYS XREAD STREAMS k k 0", invalid},
		{"GETKEYS XREADGROUP GROUP g c COUNT 2 s >", invalid},
		{"GETKEYS ZUNIONSTORE dst 2 k", invalid},
		{"GETKEYSANDFLAGS EVAL script -1", invalid},
		{"GETKEYS EVAL script 9223372036854775807", invalid},
		{"GETKEYS BZMPOP 1 9223372036854775807 k MAX", invalid},
		{"GETKEYS SORT src STORE", invalid},
	} {
		r := sess.send(append([]string{"COMMAND"}, strings.Fields(tc.args)...)...)
		if len(r.items) != 1 || len(r.errs) != 1 || r.errs[0] != tc.msg {
			t.Errorf("%s 返回 %v，期望 %q", tc.args, r.items, tc.msg)
		}
	}
}

func TestCommandDiscoveryCatalog(t *testing.T) {
	sess := discoverySession(t)
	for _, cmd := range discovery.all {
		if cmd.doc.group == "" || cmd.doc.summary == "" || cmd.doc.since == "" {
			t.Errorf("%s 缺少文档", cmd.name)
		}
		var checkArgs func([]commandArgument)
		checkArgs = func(args []commandArgument) {
			for _, arg := range args {
				if arg.kind == "key" && (arg.keyIndex < 0 || arg.keyIndex >= len(cmd.keys)) {
					t.Errorf("%s 文档引用了不存在的键描述 %d", cmd.name, arg.keyIndex)
				}
				checkArgs(arg.children)
			}
		}
		checkArgs(cmd.arguments())
	}
	for name, spec := range commandTable {
		cmd := discovery.byName[name]
		if cmd == nil || !cmd.accepts(1+spec.minArgs) || cmd.accepts(spec.minArgs) {
			t.Fatalf("%s 与命令表的 arity 不一致", name)
		}
		if name != "PUBLISH" && slices.Contains(cmd.flags, "write") != spec.write {
			t.Errorf("%s 写属性与命令表不一致", name)
		}
	}
	for _, proto := range []string{"2", "3"} {
		if r := sess.send("HELLO", proto); len(r.errs) != 0 {
			t.Fatal(r.errs)
		}
		n := strconv.Itoa(len(commandTable))
		if got := sess.send("COMMAND", "COUNT").last(); got != n {
			t.Fatalf("COUNT = %s，期望 %s", got, n)
		}
		all := sess.send("COMMAND").items
		if all[0] != "*"+n || !slices.Equal(all, sess.send("COMMAND", "INFO").items) {
			t.Fatalf("RESP%s COMMAND 与无参数 INFO 不一致", proto)
		}
		for _, args := range [][]string{{"COMMAND"}, {"COMMAND", "DOCS"}, {"COMMAND", "LIST"}, {"COMMAND", "INFO", "XGROUP", "XINFO|STREAM", "missing", "GET", "get"}} {
			r := sess.send(args...)
			if len(r.errs) != 0 {
				t.Fatalf("%v 错误 %v", args, r.errs)
			}
			if extra := consumeDiscoveryReply(t, r.items); len(extra) != 0 {
				t.Fatalf("RESP%s %v 多余 %d 项", proto, args, len(extra))
			}
		}
		null, flags, map3, map2, map1 := "(nil)", "*", "*6", "*4", "*2"
		if proto == "3" {
			null, flags, map3, map2, map1 = "_", "~", "%3", "%2", "%1"
		}
		want := []string{"*2", "*10", "mset", "-3", flags + "2", "write", "denyoom", "1", "-1", "2",
			flags + "3", "@write", "@string", "@slow", "*0", "*1", map3, "flags", flags + "2", "OW", "update",
			"begin_search", map2, "type", "index", "spec", map1, "index", "1", "find_keys", map2, "type", "range",
			"spec", map3, "lastkey", "-1", "keystep", "2", "limit", "0", "*0", null}
		if got := sess.send("command", "info", "mSeT", "missing").items; !slices.Equal(got, want) {
			t.Fatalf("RESP%s INFO MSET = %v，期望 %v", proto, got, want)
		}
		map5, map4, empty := "*10", "*8", "*0"
		if proto == "3" {
			map5, map4, empty = "%5", "%4", "%0"
		}
		want = []string{map1, "get", map5, "summary", "Returns the string value of a key.", "since", "1.0.0", "group", "string", "complexity", "O(1)",
			"arguments", "*1", map4, "name", "key", "type", "key", "key_spec_index", "0", "display_text", "key"}
		if got := sess.send("COMMAND", "DOCS", "missing", "GET", "get").items; !slices.Equal(got, want) {
			t.Fatalf("RESP%s DOCS GET = %v，期望 %v", proto, got, want)
		}
		if got := sess.send("COMMAND", "DOCS", "missing").items; !slices.Equal(got, []string{empty}) {
			t.Fatalf("未知文档应返回空映射，实际 %v", got)
		}
	}
}
