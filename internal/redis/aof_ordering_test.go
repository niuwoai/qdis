package redis

import (
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/tidwall/redcon"
)

// recordingAOF 记录追加顺序，用于验证 AOF 落盘顺序与内存变更顺序一致。
type recordingAOF struct {
	seq sync.RWMutex

	mu      sync.Mutex
	entries []recordedEntry
}

type recordedEntry struct {
	instanceID string
	db         int
	command    string
	args       []string
}

func (f *recordingAOF) RLock()   { f.seq.RLock() }
func (f *recordingAOF) RUnlock() { f.seq.RUnlock() }

func (f *recordingAOF) AppendRedis(instanceID string, db int, command string, args []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, recordedEntry{
		instanceID: instanceID,
		db:         db,
		command:    command,
		args:       append([]string(nil), args...),
	})
	return nil
}

func (f *recordingAOF) snapshot() []recordedEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedEntry(nil), f.entries...)
}

// authedConn 是一条已认证的假连接，供直接驱动 dispatch 使用。
type authedConn struct {
	replayConn
}

func newAuthedConn(instanceID string) *authedConn {
	c := &authedConn{}
	c.ctx = &connCtx{
		instanceID:    instanceID,
		authenticated: true,
		remoteAddr:    "127.0.0.1:0",
	}
	return c
}

func makeCommand(args ...string) redcon.Command {
	cmd := redcon.Command{Args: make([][]byte, len(args))}
	for i, a := range args {
		cmd.Args[i] = []byte(a)
	}
	return cmd
}

// TestAOFPreservesPerTenantOrder 验证并发写入下，AOF 重放能还原出与内存
// 完全一致的状态。
//
// 用 RPUSH 而不是 INCR：RPUSH 对顺序敏感，一旦 AOF 的追加顺序与实际执行
// 顺序错位，重放出的列表元素次序就会不同；INCR 可交换，测不出这个问题。
func TestAOFPreservesPerTenantOrder(t *testing.T) {
	const (
		tenants      = 3
		goroutines   = 8
		opsPerWorker = 40
	)

	manager := NewTenantManager()
	defer manager.Close()

	aof := &recordingAOF{}
	srv := NewServer(":0", manager)
	srv.SetAOF(aof)

	names := make([]string, tenants)
	for i := range names {
		names[i] = "tenant" + strconv.Itoa(i)
		if err := manager.CreateTenant(names[i], "p", 1<<30, 1<<24, 1<<24); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for _, name := range names {
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(name string, g int) {
				defer wg.Done()
				conn := newAuthedConn(name)
				for i := 0; i < opsPerWorker; i++ {
					value := fmt.Sprintf("%s-w%d-i%d", name, g, i)
					srv.dispatch(conn, makeCommand("RPUSH", "queue", value))
				}
			}(name, g)
		}
	}
	wg.Wait()

	// 记录内存中的最终状态
	want := make(map[string][]string, tenants)
	for _, name := range names {
		tenant, err := manager.GetTenant(name)
		if err != nil {
			t.Fatal(err)
		}
		tenant.mu.RLock()
		want[name] = append([]string(nil), tenant.GetDB(0).listKeys["queue"]...)
		tenant.mu.RUnlock()

		if got := len(want[name]); got != goroutines*opsPerWorker {
			t.Fatalf("租户 %s 应有 %d 个元素，实际 %d", name, goroutines*opsPerWorker, got)
		}
	}

	// 按记录顺序重放到一个全新的 manager
	replayed := NewTenantManager()
	defer replayed.Close()
	for _, name := range names {
		if err := replayed.CreateTenant(name, "p", 1<<30, 1<<24, 1<<24); err != nil {
			t.Fatal(err)
		}
	}
	for i, e := range aof.snapshot() {
		if err := ReplayCommand(replayed, e.instanceID, e.db, e.command, e.args); err != nil {
			t.Fatalf("重放第 %d 条失败: %v", i, err)
		}
	}

	for _, name := range names {
		tenant, err := replayed.GetTenant(name)
		if err != nil {
			t.Fatal(err)
		}
		tenant.mu.RLock()
		got := append([]string(nil), tenant.GetDB(0).listKeys["queue"]...)
		tenant.mu.RUnlock()

		if len(got) != len(want[name]) {
			t.Fatalf("租户 %s 重放后元素数不符：期望 %d，实际 %d", name, len(want[name]), len(got))
		}
		for i := range got {
			if got[i] != want[name][i] {
				t.Fatalf("租户 %s 第 %d 个元素次序不符：期望 %q，实际 %q\n"+
					"说明 AOF 的追加顺序与内存变更顺序发生了错位",
					name, i, want[name][i], got[i])
			}
		}
	}
}

// TestAOFSkipsFailedCommands 验证被拒绝的命令不会写入 AOF。
func TestAOFSkipsFailedCommands(t *testing.T) {
	manager := NewTenantManager()
	defer manager.Close()

	aof := &recordingAOF{}
	srv := NewServer(":0", manager)
	srv.SetAOF(aof)

	if err := manager.CreateTenant("t", "p", 1<<30, 1<<24, 1<<24); err != nil {
		t.Fatal(err)
	}
	conn := newAuthedConn("t")

	srv.dispatch(conn, makeCommand("RPUSH", "mylist", "a"))
	// 对 list 执行 INCR 会返回 WRONGTYPE，不应留下 AOF 记录
	srv.dispatch(conn, makeCommand("INCR", "mylist"))
	// 非法过期时间同理
	srv.dispatch(conn, makeCommand("SET", "k", "v", "EX", "0"))

	entries := aof.snapshot()
	if len(entries) != 1 {
		t.Fatalf("只有 RPUSH 应被记录，实际记录了 %d 条: %+v", len(entries), entries)
	}
	if entries[0].command != "RPUSH" {
		t.Fatalf("记录的命令应为 RPUSH，实际 %s", entries[0].command)
	}
}
