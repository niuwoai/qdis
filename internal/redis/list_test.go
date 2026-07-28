package redis

import (
	"math/rand"
	"strconv"
	"strings"
	"testing"
)

// naiveList 是用切片实现的参照物，语义直白但性能差，
// 只用来和环形缓冲对拍。
type naiveList struct{ items []string }

func (n *naiveList) pushFront(values ...string) {
	for _, v := range values {
		n.items = append([]string{v}, n.items...)
	}
}
func (n *naiveList) pushBack(values ...string) { n.items = append(n.items, values...) }
func (n *naiveList) popFront() (string, bool) {
	if len(n.items) == 0 {
		return "", false
	}
	v := n.items[0]
	n.items = n.items[1:]
	return v, true
}
func (n *naiveList) popBack() (string, bool) {
	if len(n.items) == 0 {
		return "", false
	}
	v := n.items[len(n.items)-1]
	n.items = n.items[:len(n.items)-1]
	return v, true
}

// TestListMatchesNaiveImplementation 用随机操作序列对拍，
// 确保环形缓冲的绕回、扩容、收缩在任何时刻都与朴素实现一致。
func TestListMatchesNaiveImplementation(t *testing.T) {
	l := NewList()
	naive := &naiveList{}
	rng := rand.New(rand.NewSource(20260728))

	assertSame := func(step int) {
		t.Helper()
		if l.Len() != len(naive.items) {
			t.Fatalf("step %d: 长度不符，deque=%d naive=%d", step, l.Len(), len(naive.items))
		}
		got := l.ToSlice()
		for i := range naive.items {
			if got[i] != naive.items[i] {
				t.Fatalf("step %d: 第 %d 项不符，deque=%q naive=%q", step, i, got[i], naive.items[i])
			}
		}
	}

	for step := 0; step < 5000; step++ {
		v := "v" + strconv.Itoa(step)
		switch rng.Intn(4) {
		case 0:
			l.PushFront(v)
			naive.pushFront(v)
		case 1:
			l.PushBack(v)
			naive.pushBack(v)
		case 2:
			a, ok1 := l.PopFront()
			b, ok2 := naive.popFront()
			if a != b || ok1 != ok2 {
				t.Fatalf("step %d: PopFront 不符，deque=(%q,%v) naive=(%q,%v)", step, a, ok1, b, ok2)
			}
		default:
			a, ok1 := l.PopBack()
			b, ok2 := naive.popBack()
			if a != b || ok1 != ok2 {
				t.Fatalf("step %d: PopBack 不符，deque=(%q,%v) naive=(%q,%v)", step, a, ok1, b, ok2)
			}
		}
		assertSame(step)
	}
}

// TestListMultiPushOrder 验证一次 LPUSH 多个值的顺序：
// LPUSH k a b c 之后列表是 c,b,a——这是 Redis 的语义，容易写反。
func TestListMultiPushOrder(t *testing.T) {
	l := NewList()
	l.PushFront("a", "b", "c")
	if got := strings.Join(l.ToSlice(), ","); got != "c,b,a" {
		t.Fatalf("PushFront 顺序应为 c,b,a，实际 %s", got)
	}

	l2 := NewList()
	l2.PushBack("a", "b", "c")
	if got := strings.Join(l2.ToSlice(), ","); got != "a,b,c" {
		t.Fatalf("PushBack 顺序应为 a,b,c，实际 %s", got)
	}
}

// TestListReleasesPoppedStrings 验证弹出后槽位被清空。
// 旧实现用 list[1:] 前移切片，被弹出的字符串会被底层数组一直引用住，
// 队列场景下内存只涨不落。
func TestListReleasesPoppedStrings(t *testing.T) {
	l := NewList()
	for i := 0; i < 100; i++ {
		l.PushBack("payload-" + strconv.Itoa(i))
	}
	for i := 0; i < 100; i++ {
		if _, ok := l.PopFront(); !ok {
			t.Fatalf("第 %d 次弹出失败", i)
		}
	}
	if l.Len() != 0 {
		t.Fatalf("全部弹出后长度应为 0，实际 %d", l.Len())
	}
	for i, slot := range l.buf {
		if slot != "" {
			t.Fatalf("弹空之后 buf[%d] 仍持有 %q，字符串无法被回收", i, slot)
		}
	}
}

// TestListShrinksAfterDrain 验证峰值过后容量会收缩，不会长期占着大数组。
func TestListShrinksAfterDrain(t *testing.T) {
	l := NewList()
	for i := 0; i < 10000; i++ {
		l.PushBack("v")
	}
	peak := len(l.buf)
	for i := 0; i < 9990; i++ {
		l.PopFront()
	}
	if len(l.buf) >= peak/2 {
		t.Fatalf("剩 10 个元素时容量应已收缩，峰值 %d，当前 %d", peak, len(l.buf))
	}
	if l.Len() != 10 {
		t.Fatalf("收缩不应改变元素数，实际 %d", l.Len())
	}
}

func TestListRangeAndTrim(t *testing.T) {
	build := func() *List { return ListFromSlice([]string{"a", "b", "c", "d", "e"}) }

	cases := []struct {
		name       string
		start, end int
		want       string
	}{
		{"全量", 0, -1, "a,b,c,d,e"},
		{"前两个", 0, 1, "a,b"},
		{"负数下标", -2, -1, "d,e"},
		{"越界收敛", 0, 100, "a,b,c,d,e"},
		{"起点越界", 10, 20, ""},
		{"起点大于终点", 3, 1, ""},
	}
	for _, tc := range cases {
		t.Run("Range/"+tc.name, func(t *testing.T) {
			if got := strings.Join(build().Range(tc.start, tc.end), ","); got != tc.want {
				t.Fatalf("期望 %q，实际 %q", tc.want, got)
			}
		})
		t.Run("Trim/"+tc.name, func(t *testing.T) {
			l := build()
			l.Trim(tc.start, tc.end)
			if got := strings.Join(l.ToSlice(), ","); got != tc.want {
				t.Fatalf("期望 %q，实际 %q", tc.want, got)
			}
		})
	}
}

func TestListRemove(t *testing.T) {
	cases := []struct {
		name    string
		count   int
		want    string
		removed int
	}{
		{"全部删除", 0, "b,c", 3},
		{"从头删一个", 1, "b,a,c,a", 1},
		{"从头删两个", 2, "b,c,a", 2},
		{"从尾删一个", -1, "a,b,a,c", 1},
		{"从尾删两个", -2, "a,b,c", 2},
		{"超过实际数量", 10, "b,c", 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := ListFromSlice([]string{"a", "b", "a", "c", "a"})
			removed := l.Remove(tc.count, "a")
			if removed != tc.removed {
				t.Fatalf("删除数量应为 %d，实际 %d", tc.removed, removed)
			}
			if got := strings.Join(l.ToSlice(), ","); got != tc.want {
				t.Fatalf("剩余应为 %q，实际 %q", tc.want, got)
			}
		})
	}
}

func TestListInsertAndPositions(t *testing.T) {
	l := ListFromSlice([]string{"a", "b", "c"})

	if n := l.Insert(true, "b", "x"); n != 4 {
		t.Fatalf("BEFORE 插入应返回长度 4，实际 %d", n)
	}
	if got := strings.Join(l.ToSlice(), ","); got != "a,x,b,c" {
		t.Fatalf("BEFORE 插入后应为 a,x,b,c，实际 %s", got)
	}
	if n := l.Insert(false, "b", "y"); n != 5 {
		t.Fatalf("AFTER 插入应返回长度 5，实际 %d", n)
	}
	if got := strings.Join(l.ToSlice(), ","); got != "a,x,b,y,c" {
		t.Fatalf("AFTER 插入后应为 a,x,b,y,c，实际 %s", got)
	}
	if n := l.Insert(true, "missing", "z"); n != -1 {
		t.Fatalf("pivot 不存在应返回 -1，实际 %d", n)
	}

	p := ListFromSlice([]string{"a", "b", "a", "c", "a"})
	if got := p.Positions("a", 1, 0, 0); len(got) != 3 || got[0] != 0 || got[2] != 4 {
		t.Fatalf("全部匹配下标应为 [0 2 4]，实际 %v", got)
	}
	if got := p.Positions("a", 2, 1, 0); len(got) != 1 || got[0] != 2 {
		t.Fatalf("RANK 2 应命中下标 2，实际 %v", got)
	}
	if got := p.Positions("a", -1, 1, 0); len(got) != 1 || got[0] != 4 {
		t.Fatalf("RANK -1 应命中下标 4，实际 %v", got)
	}
	if got := p.Positions("a", 1, 0, 2); len(got) != 1 {
		t.Fatalf("MAXLEN 2 只应比较前两个元素，实际命中 %v", got)
	}
	if got := p.Positions("missing", 1, 0, 0); got != nil {
		t.Fatalf("无匹配应返回空，实际 %v", got)
	}
}

func TestListCommands(t *testing.T) {
	s, tenant, db := newTestServer(t)

	zrun(s, tenant, db, "RPUSH", "L", "a", "b", "c", "d")

	if r := zrun(s, tenant, db, "LINDEX", "L", "0"); r.items[0] != "a" {
		t.Fatalf("LINDEX 0 应为 a，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LINDEX", "L", "-1"); r.items[0] != "d" {
		t.Fatalf("LINDEX -1 应为 d，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LINDEX", "L", "99"); !r.null {
		t.Fatal("LINDEX 越界应返回 nil")
	}

	if r := zrun(s, tenant, db, "LSET", "L", "1", "B"); r.items[0] != "OK" {
		t.Fatalf("LSET 应返回 OK，实际 %v / err=%q", r.items, r.err)
	}
	if r := zrun(s, tenant, db, "LRANGE", "L", "0", "-1"); strings.Join(r.items, ",") != "a,B,c,d" {
		t.Fatalf("LSET 后应为 a,B,c,d，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LSET", "L", "99", "x"); !strings.Contains(r.err, "index out of range") {
		t.Fatalf("LSET 越界应报错，实际 %q", r.err)
	}
	if r := zrun(s, tenant, db, "LSET", "missing", "0", "x"); !strings.Contains(r.err, "no such key") {
		t.Fatalf("LSET 不存在的 key 应报错，实际 %q", r.err)
	}

	if r := zrun(s, tenant, db, "LINSERT", "L", "BEFORE", "c", "bb"); r.items[0] != "5" {
		t.Fatalf("LINSERT 应返回 5，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LINSERT", "L", "AFTER", "nope", "x"); r.items[0] != "-1" {
		t.Fatalf("LINSERT pivot 不存在应返回 -1，实际 %v", r.items)
	}

	if r := zrun(s, tenant, db, "LPOS", "L", "c"); r.items[0] != "3" {
		t.Fatalf("LPOS c 应为 3，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LPOS", "L", "nope"); !r.null {
		t.Fatal("LPOS 无匹配应返回 nil")
	}

	if r := zrun(s, tenant, db, "LPOP", "L", "2"); strings.Join(r.items, ",") != "a,B" {
		t.Fatalf("LPOP 2 应为 a,B，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "RPOP", "L"); r.items[0] != "d" {
		t.Fatalf("RPOP 应为 d，实际 %v", r.items)
	}

	zrun(s, tenant, db, "LTRIM", "L", "0", "0")
	if r := zrun(s, tenant, db, "LRANGE", "L", "0", "-1"); strings.Join(r.items, ",") != "bb" {
		t.Fatalf("LTRIM 后应只剩 bb，实际 %v", r.items)
	}

	// RPOPLPUSH 与 LMOVE
	zrun(s, tenant, db, "RPUSH", "src", "1", "2", "3")
	if r := zrun(s, tenant, db, "RPOPLPUSH", "src", "dst"); r.items[0] != "3" {
		t.Fatalf("RPOPLPUSH 应返回 3，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LRANGE", "dst", "0", "-1"); strings.Join(r.items, ",") != "3" {
		t.Fatalf("dst 应为 3，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LMOVE", "src", "dst", "LEFT", "RIGHT"); r.items[0] != "1" {
		t.Fatalf("LMOVE 应返回 1，实际 %v", r.items)
	}
	if r := zrun(s, tenant, db, "LRANGE", "dst", "0", "-1"); strings.Join(r.items, ",") != "3,1" {
		t.Fatalf("dst 应为 3,1，实际 %v", r.items)
	}

	// 同一个 key 内轮转
	zrun(s, tenant, db, "DEL", "rot")
	zrun(s, tenant, db, "RPUSH", "rot", "x", "y", "z")
	zrun(s, tenant, db, "LMOVE", "rot", "rot", "RIGHT", "LEFT")
	if r := zrun(s, tenant, db, "LRANGE", "rot", "0", "-1"); strings.Join(r.items, ",") != "z,x,y" {
		t.Fatalf("自轮转后应为 z,x,y，实际 %v", r.items)
	}

	// 弹空后 key 应消失
	zrun(s, tenant, db, "DEL", "one")
	zrun(s, tenant, db, "RPUSH", "one", "only")
	zrun(s, tenant, db, "LPOP", "one")
	if typ, _ := run(s, tenant, db, "TYPE", "one"); typ != "none" {
		t.Fatalf("弹空后 key 应不存在，TYPE=%s", typ)
	}
}

func TestListCommandsWrongType(t *testing.T) {
	s, tenant, db := newTestServer(t)
	run(s, tenant, db, "SET", "str", "v")

	for _, tc := range []struct {
		cmd  string
		args []string
	}{
		{"LPUSH", []string{"str", "v"}},
		{"LPOP", []string{"str"}},
		{"LRANGE", []string{"str", "0", "-1"}},
		{"LINDEX", []string{"str", "0"}},
		{"LSET", []string{"str", "0", "v"}},
		{"LTRIM", []string{"str", "0", "1"}},
		{"LREM", []string{"str", "0", "v"}},
		{"LINSERT", []string{"str", "BEFORE", "a", "b"}},
		{"LPOS", []string{"str", "a"}},
		{"RPOPLPUSH", []string{"str", "dst"}},
	} {
		if r := zrun(s, tenant, db, tc.cmd, tc.args...); r.err != ErrMsgWrongType {
			t.Fatalf("%s 对 string 应返回 WRONGTYPE，实际 %q", tc.cmd, r.err)
		}
	}
}

func TestListPersistenceRoundTrip(t *testing.T) {
	original := []string{"a", "b", "c", "d", "e"}
	l := ListFromSlice(original)

	// 制造环绕：先弹再压，让 head 不在 0
	l.PopFront()
	l.PushBack("f")
	l.PopFront()
	l.PushBack("g")

	restored := ListFromSlice(l.ToSlice())
	if strings.Join(restored.ToSlice(), ",") != strings.Join(l.ToSlice(), ",") {
		t.Fatalf("往返后不一致：%v vs %v", restored.ToSlice(), l.ToSlice())
	}
	if got := strings.Join(l.ToSlice(), ","); got != "c,d,e,f,g" {
		t.Fatalf("环绕后内容应为 c,d,e,f,g，实际 %s", got)
	}
}
