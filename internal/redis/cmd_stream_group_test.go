package redis

import (
	"maps"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// 每个用例独立管理租户和临时目录，不启动网络服务或过期回收器。
type streamFixture struct {
	t      *testing.T
	s      *Server
	tenant *TenantStore
	db     *RedisDB
}

func newStreamFixture(t *testing.T) *streamFixture {
	t.Helper()
	m := NewTenantManagerForPersistence(t.TempDir())
	t.Cleanup(m.Close)
	if err := m.CreateTenant("streams", "", 1<<30, 1<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
	tenant, err := m.GetTenant("streams")
	if err != nil {
		t.Fatal(err)
	}
	return &streamFixture{t, NewServer(":0", m), tenant, tenant.GetDB(0)}
}

func (f *streamFixture) run(cmd string, args ...string) *replyCapture {
	f.t.Helper()
	c := &replyCapture{}
	f.s.routeCommand(c, f.tenant, f.db, cmd, args)
	if c.errMsg != "" || len(c.root) != 1 || len(c.stack) != 0 {
		f.t.Fatalf("%s 返回异常，错误 %q，顶层回复 %d，未闭合数组 %d", cmd, c.errMsg, len(c.root), len(c.stack))
	}
	f.checkMemory()
	return c
}

func (f *streamFixture) checkMemory() {
	f.t.Helper()
	var total int64
	for key, e := range f.db.entries {
		total += f.db.estimateEntryMemoryUnsafe(key, e)
	}
	if got := f.tenant.GetUsedBytes(); got != total {
		f.t.Fatalf("账面用量 %d，完整重算 %d", got, total)
	}
}

func (f *streamFixture) seed(key string, n int) *StreamGroup {
	f.t.Helper()
	f.run("XGROUP", "CREATE", key, "g", "0", "MKSTREAM")
	for i := 1; i <= n; i++ {
		f.run("XADD", key, strconv.Itoa(i)+"-0", "f", "v")
	}
	st, _ := f.db.streamVal(key)
	return st.Groups["g"]
}

// 只比较可恢复的逻辑状态，排除惰性排序索引。深拷贝避免原地更新掩盖差异。
func streamGroupState(db *RedisDB) map[string]map[string]StreamGroup {
	state := make(map[string]map[string]StreamGroup)
	for key, st := range db.GetStreamKeys() {
		state[key] = make(map[string]StreamGroup)
		for name, g := range st.Groups {
			copyGroup := *g
			copyGroup.ordered = nil
			copyGroup.Pending = make(map[StreamID]*StreamPending)
			copyGroup.Consumers = make(map[string]*StreamConsumer)
			for id, p := range g.Pending {
				cp := *p
				copyGroup.Pending[id] = &cp
			}
			for name, c := range g.Consumers {
				cc := *c
				cc.ordered = nil
				cc.Pending = maps.Clone(c.Pending)
				copyGroup.Consumers[name] = &cc
			}
			state[key][name] = copyGroup
		}
	}
	return state
}

func (f *streamFixture) reject(prefix, cmd string, args ...string) {
	f.t.Helper()
	before := streamGroupState(f.db)
	used := f.tenant.GetUsedBytes()
	c := &replyCapture{}
	f.s.routeCommand(c, f.tenant, f.db, cmd, args)
	if !strings.HasPrefix(c.errMsg, prefix) || len(c.root) != 1 || c.effCmd != "" {
		f.t.Fatalf("%s 期望错误 %q，实际 %q，写效果 %q", cmd, prefix, c.errMsg, c.effCmd)
	}
	if used != f.tenant.GetUsedBytes() || !reflect.DeepEqual(before, streamGroupState(f.db)) {
		f.t.Fatalf("%s 失败时改变了流、游标、消费者、PEL 或账面用量", cmd)
	}
	f.checkMemory()
}

func TestStreamReadGroupAtomicValidation(t *testing.T) {
	f := newStreamFixture(t)
	f.seed("one", 2)
	f.seed("two", 1)
	f.run("XADD", "no-group", "1-0", "f", "v")
	f.run("SET", "bad-type", "v")
	f.run("XREADGROUP", "GROUP", "g", "old", "COUNT", "1", "STREAMS", "one", ">")
	for _, tc := range []struct{ second, id, prefix string }{
		{"missing", ">", "NOGROUP"},
		{"no-group", ">", "NOGROUP"},
		{"bad-type", ">", "WRONGTYPE"},
		{"two", "xyz", errMsgStreamBadID},
	} {
		f.reject(tc.prefix, "XREADGROUP", "GROUP", "g", "new", "STREAMS", "one", tc.second, ">", tc.id)
		f.reject(tc.prefix, "XREADGROUP", "GROUP", "g", "old", "STREAMS", "one", tc.second, "0", tc.id)
	}
	f.reject("ERR timeout is negative", "XREADGROUP", "GROUP", "g", "new", "BLOCK", "-1", "STREAMS", "one", ">")
	f.reject(errMsgStreamBadID, "XGROUP", "CREATE", "new", "g", "xyz", "MKSTREAM")
	f.reject(errMsgNotInteger, "XGROUP", "SETID", "one", "g", "9", "ENTRIESREAD", "bad")
	f.reject(errMsgSyntax, "XGROUP", "SETID", "one", "g", "9", "ENTRIESREAD", "4", "bad")
	for _, option := range []string{"TIME", "IDLE", "RETRYCOUNT"} {
		f.reject(errMsgNotInteger, "XCLAIM", "one", "g", "new", "0", "1-0", option, "bad")
	}
}

func TestStreamQuotaRejectionProtectsAllKeys(t *testing.T) {
	for _, policy := range []EvictionPolicy{EvictNone, EvictAllKeysLRU} {
		t.Run(policy.String(), func(t *testing.T) {
			f := newStreamFixture(t)
			f.tenant.SetEvictionPolicy(policy)
			f.tenant.SetMemoryLimit(keyBaseSize("s") + streamGroupBaseSize("g") - 1)
			f.reject(errMsgMemoryLimit, "XGROUP", "CREATE", "s", "g", "0", "MKSTREAM")
			f.tenant.SetMemoryLimit(1 << 20)
			f.seed("s", 2)
			f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes())
			f.reject(errMsgMemoryLimit, "XADD", "s", "3-0", "f", "v")
			f.reject(errMsgMemoryLimit, "XGROUP", "CREATE", "s", "g2", "0")
			f.reject(errMsgMemoryLimit, "XGROUP", "CREATECONSUMER", "s", "g", "x")
			f.reject(errMsgMemoryLimit, "XREADGROUP", "GROUP", "g", "x", "NOACK", "STREAMS", "s", ">")
			f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes() + streamConsumerSize("c") + streamPendingSize(1))
			f.run("XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "s", ">")
			f.reject(errMsgMemoryLimit, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
			f.reject(errMsgMemoryLimit, "XCLAIM", "s", "g", "c", "0", "1", "2", "FORCE")
			f.reject(errMsgMemoryLimit, "XCLAIM", "s", "g", "x", "0", "1")
			f.reject(errMsgMemoryLimit, "XAUTOCLAIM", "s", "g", "x", "0", "0")
			f.tenant.SetMemoryLimit(1 << 20)
			f.seed("s2", 1)
			f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes() + 2*streamConsumerSize("x") + streamPendingSize(2) - 1)
			f.reject(errMsgMemoryLimit, "XREADGROUP", "GROUP", "g", "x", "STREAMS", "s", "s2", ">", ">")
			if f.tenant.EvictedKeys() != 0 {
				t.Fatal("被操作的流遭到淘汰")
			}
		})
	}
}

func TestStreamHistoryCursorAndRepeatedStreams(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 3)
	f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes() + streamConsumerSize("c") + streamPendingSize(3))
	r := f.run("XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "s", "s", "s", ">", ">", "1").value()
	if len(r.arr) != 3 || r.arr[2].arr[1].arr[0].arr[0].str != "2-0" || g.EntriesRead != 2 || g.Pending[StreamID{Ms: 2}].DeliveryCount != 2 {
		t.Fatalf("重复键读取顺序或计次错误，回复 %+v", r)
	}
	f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
	f.run("XDEL", "s", "2")
	history := f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", "1-0").value().arr[0].arr[1].arr
	if len(history) != 2 || history[0].arr[0].str != "2-0" || history[0].arr[1].typ != respNil || history[1].arr[0].str != "3-0" {
		t.Fatalf("历史读取未排除起点或缺少删除占位，实际 %+v", history)
	}
	if g.EntriesRead != 3 || g.Pending[StreamID{Ms: 1}].DeliveryCount != 1 || g.Pending[StreamID{Ms: 3}].DeliveryCount != 2 {
		t.Fatal("历史读取错误地推进了游标或投递次数")
	}
	if r := f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", "3").value(); len(r.arr[0].arr[1].arr) != 0 {
		t.Fatal("已到历史末尾却重复投递起点")
	}
	f.run("XGROUP", "SETID", "s", "g", maxStreamID.String())
	if f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">").value().typ != respNil {
		t.Fatal("最大游标回绕到了第一条记录")
	}
}

func TestStreamAccountingLifecycle(t *testing.T) {
	f := newStreamFixture(t)
	f.run("SET", "sentinel", strings.Repeat("v", 256))
	base := f.tenant.GetUsedBytes()
	g := f.seed("s", 100)
	f.run("XGROUP", "CREATECONSUMER", "s", "g", "c1")
	f.run("XGROUP", "CREATECONSUMER", "s", "g", "c1")
	f.run("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "s", ">")
	f.run("XREADGROUP", "GROUP", "g", "c1", "COUNT", "1", "STREAMS", "s", "0")
	f.run("XACK", "s", "g", "1", "1", "200")
	f.run("XCLAIM", "s", "g", "c2", "500", "1", "FORCE", "JUSTID")
	f.run("XDEL", "s", "2", "3")
	f.run("XCLAIM", "s", "g", "c2", "0", "2")
	r := f.run("XAUTOCLAIM", "s", "g", "c2", "0", "3", "COUNT", "2").value()
	if r.arr[0].str != "5-0" || len(r.arr[2].arr) != 1 || r.arr[2].arr[0].str != "3-0" || len(g.Pending) != 98 {
		t.Fatalf("自动认领游标、已删除列表或清理结果错误，回复 %+v", r)
	}
	f.run("XGROUP", "SETID", "s", "g", "0")
	f.run("XREADGROUP", "GROUP", "g", "c3", "COUNT", "3", "STREAMS", "s", ">")
	f.run("XGROUP", "DELCONSUMER", "s", "g", "c2")
	if len(g.Consumers["c3"].Pending) != 3 || len(g.Pending) != 98 {
		t.Fatal("组游标回退后重新分配的消息被旧消费者误删")
	}
	f.run("XGROUP", "DELCONSUMER", "s", "g", "c1")
	f.run("XGROUP", "DESTROY", "s", "g")
	f.run("XGROUP", "CREATE", "s", "g", "0")
	f.run("XREADGROUP", "GROUP", "g", "c4", "STREAMS", "s", ">")
	f.run("DEL", "s")
	if got := f.tenant.GetUsedBytes(); got != base {
		t.Fatalf("删除流后其他键的用量由 %d 变成 %d", base, got)
	}
}

func TestStreamTrimUsesNetCharge(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 2)
	f.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">")
	f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes())
	f.run("XADD", "s", "MAXLEN", "2", "3", "f", "v")
	f.reject(errMsgMemoryLimit, "XADD", "s", "MAXLEN", "2", "4", "f", "vv")
	st, _ := f.db.streamVal("s")
	if len(st.Entries) != 2 || st.Entries[0].ID.Ms != 2 || st.LastID.Ms != 3 {
		t.Fatal("失败的裁剪改变了已有条目")
	}
	f.run("XADD", "s", "MINID", "5", "4", "f", "vv")
	f.run("XADD", "s", "MAXLEN", "0", "5", "f", "v")
	if len(st.Entries) != 0 || st.MaxDeletedID.Ms != 5 || len(g.Pending) != 2 {
		t.Fatal("裁剪未正确保留 PEL 或最大删除 ID")
	}
	// 同时清掉两条孤立 PEL，释放的配额足够创建新消费者。
	f.tenant.SetMemoryLimit(f.tenant.GetUsedBytes())
	f.run("XAUTOCLAIM", "s", "g", "other", "0", "0")
}

func TestStreamRandomizedAccounting(t *testing.T) {
	f := newStreamFixture(t)
	g := f.seed("s", 32)
	rng := rand.New(rand.NewSource(17))
	for i := 0; i < 500; i++ {
		id := strconv.Itoa(1 + rng.Intn(32))
		consumer := "c" + strconv.Itoa(rng.Intn(4))
		switch rng.Intn(8) {
		case 0:
			f.run("XGROUP", "CREATECONSUMER", "s", "g", consumer)
		case 1:
			f.run("XGROUP", "DELCONSUMER", "s", "g", consumer)
		case 2:
			f.run("XCLAIM", "s", "g", consumer, "0", id, id, "FORCE")
		case 3:
			f.run("XAUTOCLAIM", "s", "g", consumer, "0", id, "COUNT", "3")
		case 4:
			f.run("XACK", "s", "g", id, id)
		case 5:
			f.run("XGROUP", "SETID", "s", "g", id)
		case 6:
			f.run("XREADGROUP", "GROUP", "g", consumer, "COUNT", "2", "STREAMS", "s", ">")
		case 7:
			f.run("XREADGROUP", "GROUP", "g", consumer, "COUNT", "1", "STREAMS", "s", id)
		}
		count := 0
		for name, c := range g.Consumers {
			for id := range c.Pending {
				if p := g.Pending[id]; p == nil || p.Consumer != name {
					t.Fatalf("第 %d 步，消费者 PEL 与组 PEL 不一致", i)
				}
				count++
			}
			if c.ordered != nil && c.ordered.Len() != len(c.Pending) {
				t.Fatalf("第 %d 步，消费者有序索引不一致", i)
			}
		}
		if count != len(g.Pending) || g.ordered != nil && g.ordered.Len() != count {
			t.Fatalf("第 %d 步，组 PEL 数量不一致", i)
		}
	}
}
