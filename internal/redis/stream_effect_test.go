package redis

import (
	"reflect"
	"strings"
	"testing"
)

// 原始命令仍由旧入口处理，内部效果直接交给与持久化入口约定的回放函数。
func (f *streamFixture) replay(e recordedEntry) {
	f.t.Helper()
	handled, err := replayStreamEffect(f.tenant, f.db, e.command, e.args)
	if !handled {
		err = ReplayCommand(f.s.manager, e.instanceID, e.db, e.command, e.args)
	}
	if err != nil {
		f.t.Fatalf("回放 %s 失败，%v", e.command, err)
	}
	f.checkMemory()
}

func TestStreamDeterministicGroupEffects(t *testing.T) {
	master := newStreamFixture(t)
	replica := newStreamFixture(t)
	log := &recordingAOF{}
	master.s.SetAOF(log)
	conn := newAuthedConn(master.tenant.InstanceID)
	defer removeConnCtx(conn)
	const group = "g\x00\xff"
	const owner = "owner\x80"
	const key = "queue\x00\x80"
	for _, args := range [][]string{
		{"XADD", key, "1-*", "f", "v"},
		{"XADD", key, "2-0", "f", "v"},
		{"XADD", key, "3-0", "f", "v"},
		{"XADD", key, "4-0", "f", "v"},
		{"XADD", "q2", "*", "f", "v"},
		{"XGROUP", "CREATE", key, group, "0", "ENTRIESREAD", "0"},
		{"XGROUP", "CREATE", "q2", group, "0"},
		{"XGROUP", "CREATECONSUMER", key, group, owner},
		{"XREADGROUP", "GROUP", group, owner, "COUNT", "3", "STREAMS", key, "q2", ">", ">"},
		{"XREADGROUP", "GROUP", group, owner, "COUNT", "1", "STREAMS", key, "1-0"},
		{"XREADGROUP", "GROUP", group, owner, "NOACK", "STREAMS", key, ">"},
		{"XCLAIM", key, group, "c2", "60000", "1-0", "2-0", "RETRYCOUNT", "42", "TIME", "1234"},
		{"XCLAIM", key, group, "c2", "0", "4-0", "FORCE", "IDLE", "7200000", "JUSTID"},
		{"XDEL", key, "3-0"},
		{"XAUTOCLAIM", key, group, "c3", "60000", "0", "COUNT", "10", "JUSTID"},
		{"XACK", key, group, "2-0"},
		{"XGROUP", "DELCONSUMER", key, group, "c2"},
	} {
		st, _ := master.db.streamVal(key)
		if args[0] == "XCLAIM" && args[4] == "60000" {
			// 只让主库第一条消息满足空闲门槛，模拟主库已过一分钟，回放却瞬间完成。
			st.Groups[group].Pending[StreamID{Ms: 1}].DeliveryTime = 1
		}
		if args[0] == "XAUTOCLAIM" {
			// 副本的绝对时间和投递次数都不能参与主库已完成的认领。
			other, _ := replica.db.streamVal(key)
			for _, id := range []StreamID{{Ms: 1}, {Ms: 4}} {
				p := other.Groups[group].Pending[id]
				p.DeliveryTime, p.DeliveryCount = nowMillis(), 99
			}
		}
		before := len(log.snapshot())
		master.s.dispatch(conn, makeCommand(args...))
		entries := log.snapshot()
		if conn.err != "" || len(entries) != before+1 {
			t.Fatalf("%s 应产生一条写效果，实际 %d，错误 %q", args[0], len(entries)-before, conn.err)
		}
		e := entries[before]
		switch args[0] {
		case "XREADGROUP", "XCLAIM", "XAUTOCLAIM":
			if e.command != streamEffectCommand {
				t.Fatalf("%s 仍在传播原始命令", args[0])
			}
		case "XADD":
			if strings.Contains(e.args[1], "*") {
				t.Fatal("传播了未解析的自动 ID")
			}
		}
		replica.replay(e)
		master.checkMemory()
		if !reflect.DeepEqual(streamGroupState(master.db), streamGroupState(replica.db)) || master.tenant.GetUsedBytes() != replica.tenant.GetUsedBytes() {
			t.Fatalf("%s 后主副本的组状态、时间、PEL、计次或账面用量不一致", args[0])
		}
		if args[0] == "XCLAIM" && args[4] == "60000" {
			g := st.Groups[group]
			p := g.Pending[StreamID{Ms: 1}]
			if p.Consumer != "c2" || p.DeliveryCount != 42 || p.DeliveryTime != 1234 || g.Pending[StreamID{Ms: 2}].Consumer != owner {
				t.Fatal("未按实际空闲时间筛选或记录 XCLAIM 结果")
			}
		}
	}
	st, _ := master.db.streamVal(key)
	g := st.Groups[group]
	if len(g.Pending) != 2 || g.EntriesRead != 4 || g.LastDelivered.Ms != 4 || len(g.Consumers["c3"].Pending) != 2 || g.Pending[StreamID{Ms: 1}].DeliveryCount != 42 {
		t.Fatal("最终组游标、投递次数或认领归属错误")
	}
	// 再从头重放整个记录序列，包含重复历史投递、认领后删除和空消费者的删除。
	restart := newStreamFixture(t)
	for _, e := range log.snapshot() {
		restart.replay(e)
	}
	if !reflect.DeepEqual(streamGroupState(master.db), streamGroupState(restart.db)) {
		t.Fatal("整段重放后的组状态与在线状态不一致")
	}
}

func TestStreamEffectValidationAndIsolation(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("one", 1)
	f.seed("two", 1)
	c := f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "one", "two", ">", ">")
	if c.effCmd != streamEffectCommand {
		t.Fatal("未记录多流效果")
	}
	target := newStreamFixture(t)
	target.seed("one", 1)
	target.seed("two", 1)
	before := streamGroupState(target.db)
	used := target.tenant.GetUsedBytes()
	for _, mutate := range []func([]string) []string{
		func(a []string) []string { return nil },
		func(a []string) []string { return a[:len(a)-1] },
		func(a []string) []string { a[len(a)-1] = "-1"; return a },
		func(a []string) []string { a[len(a)-2] = "bad"; return a },
		func(a []string) []string { a[len(a)-3] = "0-0"; return a },
		func(a []string) []string { a[len(a)-4] = "9223372036854775807"; return a },
		func(a []string) []string { a[2+streamEffectHeader+streamEffectItem] = "one"; return a },
		func(a []string) []string { a[2+streamEffectHeader+streamEffectItem] = "missing"; return a },
	} {
		args := mutate(append([]string(nil), c.effArgs...))
		handled, err := replayStreamEffect(target.tenant, target.db, c.effCmd, args)
		if !handled || err == nil || !reflect.DeepEqual(before, streamGroupState(target.db)) || target.tenant.GetUsedBytes() != used {
			t.Fatal("损坏的内部记录未被整条拒绝")
		}
	}
	client := newAuthedConn(target.tenant.InstanceID)
	defer removeConnCtx(client)
	target.s.dispatch(client, makeCommand(append([]string{c.effCmd}, c.effArgs...)...))
	if client.err == "" || !reflect.DeepEqual(before, streamGroupState(target.db)) {
		t.Fatal("客户端能够调用内部回放命令")
	}
	target.tenant.SetMemoryLimit(1)
	for i := 0; i < 2; i++ {
		if handled, err := replayStreamEffect(target.tenant, target.db, c.effCmd, c.effArgs); !handled || err != nil {
			t.Fatalf("重复回放失败，%v", err)
		}
		target.checkMemory()
		if !reflect.DeepEqual(streamGroupState(f.db), streamGroupState(target.db)) {
			t.Fatal("重复回放改变了投递次数、时间或消费者")
		}
	}
}

func TestStreamEffectLegacyReplay(t *testing.T) {
	f := newStreamFixture(t)
	for _, cmd := range [][]string{
		{"XADD", "s", "1-0", "f", "v"},
		{"XGROUP", "CREATE", "s", "g", "0"},
		{"XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"},
		{"XCLAIM", "s", "g", "other", "0", "1-0", "TIME", "1"},
		{"XAUTOCLAIM", "s", "g", "third", "60000", "0"},
	} {
		f.replay(recordedEntry{instanceID: f.tenant.InstanceID, command: cmd[0], args: cmd[1:]})
	}
	st, _ := f.db.streamVal("s")
	if p := st.Groups["g"].Pending[StreamID{Ms: 1}]; p.Consumer != "third" || p.DeliveryCount != 3 {
		t.Fatal("旧版原始命令不能继续回放")
	}
}

func TestStreamEffectIncludesOnlyTouchedIDs(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("s", 300)
	f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
	for _, c := range []*replyCapture{
		f.run("XAUTOCLAIM", "s", "g", "other", "0", "299", "COUNT", "1"),
		f.run("XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "s", "298"),
		f.run("XCLAIM", "s", "g", "other", "0", "5", "5"),
	} {
		if c.effCmd != streamEffectCommand || len(c.effArgs) != 2+streamEffectHeader+streamEffectItem {
			t.Fatalf("单条操作记录了多余的 PEL 项，参数数 %d", len(c.effArgs))
		}
	}
}
