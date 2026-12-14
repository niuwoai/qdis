package redis

import (
	"strings"
	"testing"
)

func TestStreamBlockNestedAndLegacy(t *testing.T) {
	for _, context := range []string{"EXEC", "Lua", "Replay"} {
		t.Run(context, func(t *testing.T) {
			f := newStreamFixture(t)
			g := f.seed("s", 1)
			log := &recordingAOF{}
			f.s.SetAOF(log)
			c := f.client(2)
			read := []string{"XREAD", "BLOCK", "0", "STREAMS", "s", "$"}
			group := []string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">"}
			switch context {
			case "EXEC":
				f.send(c, "MULTI")
				f.send(c, read...)
				f.send(c, group...)
				f.send(c, group...)
				got := streamReply(t, f.async(c, "EXEC"))
				if !strings.HasPrefix(got, "*3\r\n*-1\r\n*1\r\n") || !strings.HasSuffix(got, "*-1\r\n") {
					t.Fatalf("EXEC 空读或立即投递返回 %q", got)
				}
			case "Lua":
				const script = `
local a = redis.call('XREAD','BLOCK','0','STREAMS','s','$')
local b = redis.call('XREADGROUP','GROUP','g','c','BLOCK','0','STREAMS','s','>')
local c = redis.call('XREADGROUP','GROUP','g','c','BLOCK','0','STREAMS','s','>')
if a == false and c == false then return b[1][2][1][1] end
return 'bad'`
				if got := streamReply(t, f.async(c, "EVAL", script, "0")); got != "$3\r\n1-0\r\n" {
					t.Fatalf("Lua 空读或立即投递返回 %q", got)
				}
			case "Replay":
				for _, cmd := range [][]string{read, group, group} {
					if err := ReplayCommand(f.s.manager, f.tenant.InstanceID, 0, cmd[0], cmd[1:]); err != nil {
						t.Fatal(err)
					}
				}
			}
			if f.tenant.blocking.waiterCount() != 0 || len(g.Pending) != 1 || g.EntriesRead != 1 {
				t.Fatal("执行上下文造成额外等待或投递")
			}
			entries := journalEffects(t, log.snapshot())
			if context != "Replay" && len(entries) == 0 {
				t.Fatal("缺少消费组日志")
			}
			for _, e := range entries {
				if e.command != streamEffectCommand {
					t.Fatalf("记录了原始命令 %q", e.command)
				}
			}
		})
	}
}

func TestStreamBlockCursorChanges(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("s", 1)
	writer := f.client(2)
	f.send(writer, "XGROUP", "SETID", "s", "g", "$")
	group := f.async(f.client(2), "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">")
	plain := f.async(f.client(2), "XREAD", "BLOCK", "0", "STREAMS", "target", "$")
	f.waiters(2)
	f.send(writer, "XGROUP", "SETID", "s", "g", "0")
	if got := streamReply(t, group); !strings.Contains(got, "1-0") {
		t.Fatalf("游标回退未唤醒组读取 %q", got)
	}
	f.send(writer, "RENAME", "s", "target")
	if got := streamReply(t, plain); !strings.Contains(got, "1-0") {
		t.Fatalf("流移入未唤醒读取 %q", got)
	}
}

func TestStreamBlockCrossDBCopy(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("s", 1)
	writer, reader := f.client(2), f.client(3)
	if got := f.send(reader, "SELECT", "1"); got != "+OK\r\n" {
		t.Fatal(got)
	}
	plain := f.async(reader, "XREAD", "BLOCK", "0", "STREAMS", "s", "$")
	f.waiters(1)
	if got := f.send(writer, "COPY", "s", "s", "DB", "1"); got != ":1\r\n" {
		t.Fatal(got)
	}
	if got := streamReply(t, plain); !strings.HasPrefix(got, "%1\r\n") || !strings.Contains(got, "1-0") {
		t.Fatalf("跨库复制未唤醒目标库读者 %q", got)
	}
	if got := f.send(reader, "XGROUP", "SETID", "s", "g", "$"); got != "+OK\r\n" {
		t.Fatal(got)
	}
	group := f.async(reader, "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">")
	f.waiters(1)
	if got := f.send(writer, "COPY", "s", "s", "DB", "1", "REPLACE"); got != ":1\r\n" {
		t.Fatal(got)
	}
	if got := streamReply(t, group); !strings.HasPrefix(got, "-NOGROUP") {
		t.Fatalf("旧组读者不应消费替换后的同名组 %q", got)
	}
	f.waiters(0)
	if got := f.send(reader, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"); !strings.Contains(got, "1-0") {
		t.Fatalf("替换后新组游标异常 %q", got)
	}
}

func TestStreamBlockNoLostWakeup(t *testing.T) {
	f := newStreamFixture(t)
	writer := f.client(2)
	for i := 0; i < 64; i++ {
		r := f.async(f.client(2), "XREAD", "BLOCK", "0", "STREAMS", "s", "s", "0", "0")
		f.send(writer, "XADD", "s", "1", "f", "v")
		if reply := streamReply(t, r); strings.Count(reply, "1-0") != 2 {
			t.Fatalf("第 %d 次多键唤醒 %q", i, reply)
		}
		f.send(writer, "DEL", "s")
	}
	f.waiters(0)
}

func TestStreamBlockWriteFailure(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("s", 0)
	log := &failedJournal{}
	f.s.SetAOF(log)
	args := []string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">"}
	r := f.async(f.client(3), args...)
	f.waiters(1)
	f.s.routeCommand(&replyCapture{}, f.tenant, f.db, "XADD", []string{"s", "1", "f", "v"})
	if got := streamReply(t, r); got != "-"+errAOFWrite+"\r\n" || log.attempts != 1 {
		t.Fatalf("日志确认前泄漏成功帧 %q", got)
	}
	if got := streamReply(t, f.async(f.client(3), args...)); got != "-"+errAOFDown+"\r\n" {
		t.Fatalf("不可用日志仍允许等待 %q", got)
	}
	f.waiters(0)
}

func TestStreamBlockReplica(t *testing.T) {
	old := ReplicaMode.Swap(false)
	t.Cleanup(func() { ReplicaMode.Store(old) })
	f := newStreamFixture(t)
	g := f.seed("s", 0)
	group := []string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">"}
	waiting := f.async(f.client(2), group...)
	f.waiters(1)
	ReplicaMode.Store(true)
	if got := f.send(f.client(2), group...); got != "-"+errReplicaReadOnly+"\r\n" {
		t.Fatalf("副本未拒绝消费组写 %q", got)
	}
	reader := f.async(f.client(2), "XREAD", "BLOCK", "0", "STREAMS", "s", "$")
	f.waiters(2)
	if err := ReplayCommand(f.s.manager, f.tenant.InstanceID, 0, "XADD", []string{"s", "1", "f", "v"}); err != nil {
		t.Fatal(err)
	}
	if got := streamReply(t, waiting); got != "-"+errReplicaReadOnly+"\r\n" || len(g.Pending) != 0 {
		t.Fatalf("换角色后仍然完成组投递 %q", got)
	}
	if got := streamReply(t, reader); !strings.Contains(got, "1-0") {
		t.Fatalf("副本普通读未被回放唤醒 %q", got)
	}
}
