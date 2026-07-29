package redis

import (
	"testing"
	"time"
)

// TestMPopReplicatesAsFixedPop 验证多键与阻塞弹出改写成确定的非阻塞形式。
//
// 两件事必须固化，否则从节点收敛不了：
//  1. **选中的 key**。LMPOP 扫多个 key 取第一个非空的，重放时各 key 的状态
//     未必相同，会挑中另一个。
//  2. **命令本身**。BZPOPMIN 原样重放会在没数据时把重放线程挂死。
func TestMPopReplicatesAsFixedPop(t *testing.T) {
	cases := []struct {
		name    string
		setup   [][]string
		cmd     []string
		wantCmd string
		wantKey string
		wantN   string
	}{
		{
			name:    "LMPOP 固化到实际选中的 key",
			setup:   [][]string{{"RPUSH", "l2", "x", "y", "z"}},
			cmd:     []string{"LMPOP", "2", "l1", "l2", "LEFT", "COUNT", "2"},
			wantCmd: "LPOP", wantKey: "l2", wantN: "2",
		},
		{
			name:    "LMPOP RIGHT 记 RPOP",
			setup:   [][]string{{"RPUSH", "l1", "a", "b"}},
			cmd:     []string{"LMPOP", "1", "l1", "RIGHT"},
			wantCmd: "RPOP", wantKey: "l1", wantN: "1",
		},
		{
			name:    "ZMPOP MIN 记 ZPOPMIN",
			setup:   [][]string{{"ZADD", "z2", "1", "a", "2", "b", "3", "c"}},
			cmd:     []string{"ZMPOP", "2", "z1", "z2", "MIN", "COUNT", "2"},
			wantCmd: "ZPOPMIN", wantKey: "z2", wantN: "2",
		},
		{
			name:    "ZMPOP MAX 记 ZPOPMAX",
			setup:   [][]string{{"ZADD", "z1", "1", "a"}},
			cmd:     []string{"ZMPOP", "1", "z1", "MAX"},
			wantCmd: "ZPOPMAX", wantKey: "z1", wantN: "1",
		},
		{
			// COUNT 超过实际长度时，记的必须是**真弹出的条数**，
			// 不是请求的条数——否则重放会多弹
			name:    "COUNT 超长时记实际条数",
			setup:   [][]string{{"RPUSH", "l1", "a", "b"}},
			cmd:     []string{"LMPOP", "1", "l1", "LEFT", "COUNT", "100"},
			wantCmd: "LPOP", wantKey: "l1", wantN: "2",
		},
		{
			name:    "BLMPOP 有数据时记 LPOP 而非自身",
			setup:   [][]string{{"RPUSH", "l1", "a", "b"}},
			cmd:     []string{"BLMPOP", "0", "1", "l1", "LEFT"},
			wantCmd: "LPOP", wantKey: "l1", wantN: "1",
		},
		{
			name:    "BZMPOP 有数据时记 ZPOPMIN 而非自身",
			setup:   [][]string{{"ZADD", "z1", "1", "a"}},
			cmd:     []string{"BZMPOP", "0", "1", "z1", "MIN"},
			wantCmd: "ZPOPMIN", wantKey: "z1", wantN: "1",
		},
		{
			name:    "BZPOPMIN 记 ZPOPMIN",
			setup:   [][]string{{"ZADD", "z2", "1", "a", "2", "b"}},
			cmd:     []string{"BZPOPMIN", "z1", "z2", "0"},
			wantCmd: "ZPOPMIN", wantKey: "z2", wantN: "1",
		},
		{
			name:    "BZPOPMAX 记 ZPOPMAX",
			setup:   [][]string{{"ZADD", "z1", "1", "a", "2", "b"}},
			cmd:     []string{"BZPOPMAX", "z1", "0"},
			wantCmd: "ZPOPMAX", wantKey: "z1", wantN: "1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newTxManager(t)
			aof := &recordingAOF{}
			srv := NewServer(":0", m)
			srv.SetAOF(aof)
			sess := &txSession{s: srv, tenant: mustTenant(m), conn: newTxConnFor("t")}

			for _, c := range tc.setup {
				sess.send(c...)
			}
			sess.send(tc.cmd...)

			entries := aof.snapshot()
			last := entries[len(entries)-1]
			if last.command != tc.wantCmd {
				t.Fatalf("AOF 应记录 %s，实际 %s %v", tc.wantCmd, last.command, last.args)
			}
			if len(last.args) != 2 || last.args[0] != tc.wantKey || last.args[1] != tc.wantN {
				t.Fatalf("AOF 参数应为 [%s %s]，实际 %v", tc.wantKey, tc.wantN, last.args)
			}
		})
	}
}

// TestMPopEmptyDoesNotWriteAOF 全空时不该产生任何 AOF 记录。
func TestMPopEmptyDoesNotWriteAOF(t *testing.T) {
	m := newTxManager(t)
	aof := &recordingAOF{}
	srv := NewServer(":0", m)
	srv.SetAOF(aof)
	sess := &txSession{s: srv, tenant: mustTenant(m), conn: newTxConnFor("t")}

	before := len(aof.snapshot())
	sess.send("LMPOP", "2", "nokey1", "nokey2", "LEFT")
	sess.send("ZMPOP", "1", "nokey3", "MIN")
	if got := len(aof.snapshot()); got != before {
		t.Fatalf("没弹出任何东西时不该写 AOF，多了 %d 条", got-before)
	}
}

// TestBlockingMPopDegradesInTransaction 事务里阻塞版必须退化为非阻塞。
//
// MULTI/EXEC 持着屏障写锁，真阻塞下去会把整个租户挂死——
// 没人能再写入来唤醒它，这是个死锁而不是等待。
func TestBlockingMPopDegradesInTransaction(t *testing.T) {
	m := newTxManager(t)
	sess := newTxSession(t, m, "t")

	// 先确认三条命令都能正常入队。入队就报错的话，EXEC 一样会「立刻返回」，
	// 那样这个测试即使在死锁修复被撤掉后也照样绿。
	sess.send("MULTI")
	for _, c := range [][]string{
		{"BLMPOP", "0", "1", "nokey", "LEFT"},
		{"BZMPOP", "0", "1", "nokey", "MIN"},
		{"BZPOPMIN", "nokey", "0"},
	} {
		if got := sess.send(c...).last(); got != "QUEUED" {
			t.Fatalf("%v 入队应返回 QUEUED，实际 %q", c, got)
		}
	}

	// 超时给的是 0（无限等待）。没退化成非阻塞的话，这里会永远挂住——
	// 事务持着屏障写锁，没有第二个写者能进来唤醒它。
	done := make(chan []string, 1)
	go func() { done <- sess.send("EXEC").items }()

	select {
	case items := <-done:
		// items[0] 是数组头，其后是三条结果。
		// BLMPOP/BZMPOP 回 nil，BZPOPMIN 回空数组（*-1），都表示「没弹到东西」。
		want := []string{"*3", "(nil)", "(nil)", "*-1"}
		if len(items) != len(want) {
			t.Fatalf("EXEC 应返回 %v，实际 %v", want, items)
		}
		for i := range want {
			if items[i] != want[i] {
				t.Fatalf("EXEC 应返回 %v，实际 %v", want, items)
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("EXEC 超过 5 秒未返回：阻塞命令在事务里没有退化为非阻塞")
	}
}
