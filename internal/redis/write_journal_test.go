package redis

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func journalEffects(t *testing.T, entries []recordedEntry) []recordedEntry {
	t.Helper()
	var all []recordedEntry
	for _, entry := range entries {
		if entry.command != batchCommand {
			all = append(all, entry)
			continue
		}
		batch, err := decodeWriteBatch(entry.args)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range batch {
			all = append(all, recordedEntry{entry.instanceID, e.db, e.cmd, e.args})
		}
	}
	return all
}

type failedJournal struct {
	recordingAOF
	attempts int
}

func (f *failedJournal) AppendRedis(string, int, string, []string) error {
	f.attempts++
	return errors.New("injected append failure")
}

func TestWriteFailureReturnsOnlyOneErrorFrame(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup [][]string
		cmd   []string
	}{
		{"SET", nil, []string{"SET", "key", "value"}},
		{"EXEC", [][]string{{"MULTI"}, {"SET", "key", "value"}, {"INCR", "counter"}}, []string{"EXEC"}},
		{"Lua", nil, []string{"EVAL", `redis.call('set','key','value'); return redis.call('incr','counter')`, "0"}},
		{"BLPOP", [][]string{{"RPUSH", "q", "a"}}, []string{"BLPOP", "q", "1"}},
		{"BLMPOP", [][]string{{"RPUSH", "q", "a"}}, []string{"BLMPOP", "1", "2", "empty", "q", "LEFT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, proto := range []int{2, 3} {
				sess := newTxSession(t, newTxManager(t), "t")
				getConnCtx(sess.conn).proto = proto
				for _, cmd := range tc.setup {
					if got := sess.send(cmd...); len(got.errs) != 0 {
						t.Fatal(got.errs)
					}
				}
				log := &failedJournal{}
				sess.s.SetAOF(log)
				out := &bufferConn{base: sess.conn}
				sess.s.dispatch(out, makeCommand(tc.cmd...))
				if got := string(out.take()); got != "-"+errAOFWrite+"\r\n" {
					t.Fatalf("RESP%d failure frame %q", proto, got)
				}
				sess.s.dispatch(out, makeCommand("SET", "later", "unsafe"))
				if got := string(out.take()); got != "-"+errAOFDown+"\r\n" || log.attempts != 1 {
					t.Fatalf("subsequent frame %q, attempts %d", got, log.attempts)
				}
				if got := sess.send("GET", "later"); got.last() == "unsafe" {
					t.Fatal("unhealthy log accepted write")
				}
			}
		})
	}
}

func TestJournalBlockingEffectsOnce(t *testing.T) {
	for _, context := range []string{"lua", "exec"} {
		for _, items := range [][]string{nil, {"a"}, {"a", "b", "c"}} {
			t.Run(context+strings.Join(items, ""), func(t *testing.T) {
				sess := newTxSession(t, newTxManager(t), "t")
				log := &recordingAOF{}
				sess.s.SetAOF(log)
				if len(items) > 0 {
					sess.send(append([]string{"RPUSH", "q"}, items...)...)
				}
				if context == "exec" {
					sess.send("MULTI")
					sess.send("BLPOP", "q", "0")
					sess.send("EXEC")
				} else {
					sess.send("EVAL", `return redis.call('blpop','q',0)`, "0")
				}
				entries := log.snapshot()
				if len(items) == 0 && len(entries) != 0 || len(items) > 0 && (len(entries) != 2 || entries[1].command != "LPOP") {
					t.Fatalf("effects %+v", entries)
				}
				m := newTxManager(t)
				for _, e := range entries {
					if err := ReplayCommand(m, e.instanceID, e.db, e.command, e.args); err != nil {
						t.Fatal(err)
					}
				}
				if got := newTxSession(t, m, "t").send("LRANGE", "q", "0", "-1").items; len(got) != max(1, len(items)) || len(items) > 1 && got[1] != "b" {
					t.Fatalf("replayed %q", got)
				}
			})
		}
	}
}

func TestReplicaDelayedPersistAndRecovery(t *testing.T) {
	old := ReplicaMode.Swap(true)
	t.Cleanup(func() { ReplicaMode.Store(old) })
	m := newWatchExpiryManager(t)
	client := newTxSession(t, m, "t")
	tenant := client.tenant
	at := time.Unix(1, 0).UnixNano()
	for _, op := range [][]string{
		{"SET", "keep", "saved", "PX", "1000"},
		{"PSETEX", "drop", "1000", "expired"},
	} {
		if err := ReplayCommandAt(m, "t", 0, op[0], op[1:], at); err != nil {
			t.Fatal(err)
		}
	}
	if err := ReplayCommandAt(m, "t", 0, "PERSIST", nil, time.Now().UnixNano()); err == nil || tenant.appliedAt.Load() != at {
		t.Fatal("failed record advanced replica expiration clock")
	}
	tenant.collectExpired()
	if client.send("GET", "keep").nulls != 1 || tenant.GetKeyCount() != 2 {
		t.Fatal("replica discarded or exposed history")
	}
	if err := ReplayCommandAt(m, "t", 0, "PERSIST", []string{"keep"}, at+int64(500*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := m.FinishRecovery(); err != nil {
		t.Fatal(err)
	}
	if tenant.GetKeyCount() != 1 || client.send("GET", "keep").last() != "saved" || tenant.GetUsedBytes() != tenant.EstimateMemory("keep", "saved") {
		t.Fatal("final cleanup lost the persisted value or retained expired quota")
	}
}

func TestJournalBatchAndHistory(t *testing.T) {
	sess := newTxSession(t, newTxManager(t), "t")
	log := &recordingAOF{}
	sess.s.SetAOF(log)
	sess.send("MULTI")
	sess.send("SET", "k", "a")
	sess.send("SELECT", "1")
	sess.send("SET", "k", "b")
	sess.send("EXEC")
	entries := log.snapshot()
	if len(entries) != 1 || entries[0].command != batchCommand {
		t.Fatalf("expected one batch, got %+v", entries)
	}
	m := newTxManager(t)
	e := entries[0]
	if err := ReplayCommand(m, "t", e.db, e.command, e.args[:len(e.args)-1]); err == nil {
		t.Fatal("accepted truncated batch")
	}
	probe := newTxSession(t, m, "t")
	if probe.send("GET", "k").nulls != 1 {
		t.Fatal("committed truncated batch prefix")
	}
	if err := ReplayCommand(m, "t", e.db, e.command, e.args); err != nil {
		t.Fatal(err)
	}
	if got := probe.send("GET", "k").last(); got != "a" {
		t.Fatal(got)
	}
	probe.send("SELECT", "1")
	if got := probe.send("GET", "k").last(); got != "b" {
		t.Fatal(got)
	}
	resume := m.PauseExpiration()
	defer resume()
	for _, cmd := range [][]string{{"SET", "x", "saved", "PXAT", "2000"}, {"PERSIST", "x"}, {"SET", "n", "7", "PXAT", "2000"}, {"INCR", "n"}} {
		if err := ReplayCommandAt(m, "t", 1, cmd[0], cmd[1:], time.Unix(1, 0).UnixNano()); err != nil {
			t.Fatal(err)
		}
	}
	if got := probe.send("GET", "x").last(); got != "saved" {
		t.Fatal(got)
	}
	if got := probe.send("GET", "n"); got.nulls != 1 {
		t.Fatalf("expired counter revived %v", got.items)
	}
}
