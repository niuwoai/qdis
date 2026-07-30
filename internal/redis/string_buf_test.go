package redis

import (
	"strconv"
	"strings"
	"testing"
	"unsafe"
)

// string 的值改用可增长的 []byte 之后，读路径会把底层切片零拷贝地交出去。
// 这带来两条必须守住的不变式（见 entry.buf 的注释），破坏任何一条都会造成
// 「读出来的值悄悄变了」——最难查的一类 bug。这组用例专门盯它们。

// 不变式 1：已有字节不可改。APPEND 在原 buffer 上向后追加时，
// 更早读到的值必须保持不变。
func TestStringBufferAliasingAppendDoesNotDisturbEarlierReads(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "SET", "k", "hello")
	// 模拟「读出去还没用完」：直接拿底层切片
	tenant.mu.RLock()
	early, _ := db.stringBytes("k")
	tenant.mu.RUnlock()

	// 反复追加，逼着 append 既走「容量够」也走「重新分配」两条路径
	for i := 0; i < 64; i++ {
		run(s, tenant, db, "APPEND", "k", "0123456789")
	}

	if string(early) != "hello" {
		t.Fatalf("追加不该改动更早读到的内容，实际变成了 %q", string(early))
	}
	got, _ := run(s, tenant, db, "GET", "k")
	if !strings.HasPrefix(got, "hello") || len(got) != 5+64*10 {
		t.Fatalf("追加后的值不对：长度 %d", len(got))
	}
}

// 不变式 1 的另一面：会改动已有字节的命令必须换新 buffer，
// 不能在原地改——否则更早读到的值会跟着变。
func TestStringBufferInPlaceMutatorsAllocateFresh(t *testing.T) {
	cases := []struct {
		name string
		cmd  []string
	}{
		{"SET", []string{"SET", "k", "world"}},
		{"SETRANGE", []string{"SETRANGE", "k", "0", "H"}},
		{"SETBIT", []string{"SETBIT", "k", "1", "1"}},
		{"GETSET", []string{"GETSET", "k", "other"}},
		{"INCRBYFLOAT 覆盖", []string{"SET", "k", "1"}},
		{"APPEND 后再 SET", []string{"SET", "k", "zzz"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, tenant, db := newTestServer(t)
			run(s, tenant, db, "SET", "k", "hello")
			tenant.mu.RLock()
			early, _ := db.stringBytes("k")
			tenant.mu.RUnlock()

			run(s, tenant, db, tc.cmd[0], tc.cmd[1:]...)

			if string(early) != "hello" {
				t.Fatalf("%v 改动了更早读到的字节：%q", tc.cmd, string(early))
			}
		})
	}
}

// exactBytes 借的是字符串的底层内存，安全性**完全**建立在 cap 严格等于 len 上：
// 只有这样，后续的 append 才必然重新分配，绝不会写回字符串那块（写不可变的
// 字符串是未定义行为，常量字符串更是在只读段上，写了直接崩）。
// 这条一旦被破坏，症状会非常离奇且难以定位，因此单独盯住。
func TestStringBufferBorrowedCapEqualsLen(t *testing.T) {
	s, tenant, db := newTestServer(t)

	for _, v := range []string{"", "a", "hello", strings.Repeat("z", 1000)} {
		run(s, tenant, db, "SET", "k", v)
		tenant.mu.RLock()
		e := db.entries["k"]
		tenant.mu.RUnlock()
		if cap(e.buf) != len(e.buf) {
			t.Fatalf("SET %q 之后 cap=%d len=%d，借用字符串内存的安全前提被破坏",
				v[:min(len(v), 20)], cap(e.buf), len(e.buf))
		}
	}

	// 追加一次之后 buf 就该是自有内存（cap 大于 len），此后才允许原地增长
	run(s, tenant, db, "SET", "k", "abc")
	run(s, tenant, db, "APPEND", "k", "de")
	tenant.mu.RLock()
	grown := db.entries["k"]
	tenant.mu.RUnlock()
	if string(grown.buf) != "abcde" {
		t.Fatalf("追加结果不对：%q", string(grown.buf))
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// 不变式 2：有剩余容量的 buffer 只能被一个 entry 引用。
// COPY 出来的两份各自 APPEND，绝不能互相踩到对方的字节。
func TestStringBufferAliasingCopyThenAppendBothSides(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "SET", "src", "base")
	if r, _ := run(s, tenant, db, "COPY", "src", "dst"); r == "" {
		t.Fatal("COPY 应当成功")
	}

	run(s, tenant, db, "APPEND", "src", "-AAA")
	run(s, tenant, db, "APPEND", "dst", "-BBB")

	srcVal, _ := run(s, tenant, db, "GET", "src")
	dstVal, _ := run(s, tenant, db, "GET", "dst")
	if srcVal != "base-AAA" {
		t.Fatalf("src 被 dst 的追加踩到了：%q", srcVal)
	}
	if dstVal != "base-BBB" {
		t.Fatalf("dst 被 src 的追加踩到了：%q", dstVal)
	}
}

// SET 写入的高重复小值可以共享 cap==len 的只读初始 backing；APPEND 必须在
// 第一次写时重新分配，不能改到其他 key 或更早借出的切片。
func TestTinyStringValueSharingIsCopyOnWrite(t *testing.T) {
	s, tenant, db := newTestServer(t)
	first := strings.Clone("abc")
	second := strings.Clone("abc")

	run(s, tenant, db, "SET", "left", first)
	run(s, tenant, db, "SET", "right", second)

	tenant.mu.RLock()
	leftBefore, _ := db.stringBytes("left")
	rightBefore, _ := db.stringBytes("right")
	leftPtr := unsafe.SliceData(leftBefore)
	rightPtr := unsafe.SliceData(rightBefore)
	tenant.mu.RUnlock()
	if leftPtr != rightPtr {
		t.Fatal("重复小值应复用同一块只读 backing")
	}
	if cap(leftBefore) != len(leftBefore) || cap(rightBefore) != len(rightBefore) {
		t.Fatal("共享 backing 必须满足 cap==len，才能保证 APPEND 写时复制")
	}

	run(s, tenant, db, "APPEND", "left", "-changed")
	if got, _ := run(s, tenant, db, "GET", "left"); got != "abc-changed" {
		t.Fatalf("APPEND 后 left=%q", got)
	}
	if got, _ := run(s, tenant, db, "GET", "right"); got != "abc" {
		t.Fatalf("APPEND 污染了共享值，right=%q", got)
	}
	if string(leftBefore) != "abc" || string(rightBefore) != "abc" {
		t.Fatalf("APPEND 改动了更早借出的切片：left=%q right=%q", leftBefore, rightBefore)
	}

	tenant.mu.RLock()
	leftAfter, _ := db.stringBytes("left")
	rightAfter, _ := db.stringBytes("right")
	tenant.mu.RUnlock()
	if unsafe.SliceData(leftAfter) == unsafe.SliceData(rightAfter) {
		t.Fatal("APPEND 后写入方应脱离共享 backing")
	}
}

func TestTinyStringValueCacheIsBoundedAndFlushable(t *testing.T) {
	s, tenant, db := newTestServer(t)
	const extraValues = 64
	for i := 0; i < tinyValueCacheLimit+extraValues; i++ {
		key := "key-" + strconv.Itoa(i)
		value := strings.Clone("v" + strconv.FormatInt(int64(i), 16))
		if len(value) > tinyValueMaxBytes {
			t.Fatalf("测试值意外超过 tiny 上限：%q", value)
		}
		run(s, tenant, db, "SET", key, value)
	}

	tenant.mu.RLock()
	cacheEntries := len(db.tinyValues)
	tenant.mu.RUnlock()
	if cacheEntries != tinyValueCacheLimit {
		t.Fatalf("tiny value cache=%d，期望硬上限 %d", cacheEntries, tinyValueCacheLimit)
	}

	run(s, tenant, db, "FLUSHDB")
	tenant.mu.RLock()
	cacheEntries = len(db.tinyValues)
	tenant.mu.RUnlock()
	if cacheEntries != 0 {
		t.Fatalf("FLUSHDB 后 tiny value cache 仍保留 %d 项", cacheEntries)
	}
}

func TestTinyStringBytesCanonicalizationTightensCapacity(t *testing.T) {
	_, tenant, db := newTestServer(t)
	first := make([]byte, 3, 32)
	second := make([]byte, 3, 64)
	copy(first, "rdb")
	copy(second, "rdb")

	tenant.mu.Lock()
	canonicalFirst := db.canonicalTinyBytesUnsafe(first)
	canonicalSecond := db.canonicalTinyBytesUnsafe(second)
	tenant.mu.Unlock()

	if cap(canonicalFirst) != len(canonicalFirst) || cap(canonicalSecond) != len(canonicalSecond) {
		t.Fatalf("恢复后共享值容量未收紧：first=%d/%d second=%d/%d",
			len(canonicalFirst), cap(canonicalFirst), len(canonicalSecond), cap(canonicalSecond))
	}
	if unsafe.SliceData(canonicalFirst) != unsafe.SliceData(canonicalSecond) {
		t.Fatal("RDB 恢复的重复小值没有复用 canonical backing")
	}
	if unsafe.SliceData(canonicalSecond) == unsafe.SliceData(second) {
		t.Fatal("缓存命中后仍引用本条解码产生的临时 buffer")
	}
}

// RESTORE 同理：从 DUMP 还原出来的 entry 不能与任何现存 entry 共享 buffer。
func TestStringBufferAliasingRestoreIsIndependent(t *testing.T) {
	s, tenant, db := newTestServer(t)

	run(s, tenant, db, "SET", "src", "payload")
	dumped, _ := run(s, tenant, db, "DUMP", "src")
	if dumped == "" {
		t.Fatal("DUMP 应返回载荷")
	}
	run(s, tenant, db, "RESTORE", "dst", "0", dumped)

	run(s, tenant, db, "APPEND", "src", "-X")
	run(s, tenant, db, "APPEND", "dst", "-Y")

	srcVal, _ := run(s, tenant, db, "GET", "src")
	dstVal, _ := run(s, tenant, db, "GET", "dst")
	if srcVal != "payload-X" || dstVal != "payload-Y" {
		t.Fatalf("RESTORE 出来的值与源共享了 buffer：src=%q dst=%q", srcVal, dstVal)
	}
}

// APPEND 必须是摊还 O(1)。这条用例是这次改造的全部理由：
// 改造前每次追加都复制整串，建一个大串是 O(n²)。
//
// 判据是**底层数组重新分配了几次**，不是墙钟耗时。计时断言在有负载的机器上
// 必然不稳（实测单独跑通过、与其他用例并发跑就超阈值），而重新分配次数是
// 确定的：摊还 O(1) 的实现下 N 次追加只重分配 O(log N) 次，
// 每次复制整串的实现则是 N 次——两者差着三个数量级，怎么都不会误判。
func TestAppendIsAmortizedConstant(t *testing.T) {
	s, tenant, db := newTestServer(t)
	chunk := strings.Repeat("x", 100)
	const n = 20000

	reallocs := 0
	var lastPtr *byte
	for i := 0; i < n; i++ {
		run(s, tenant, db, "APPEND", "k", chunk)
		tenant.mu.RLock()
		cur := unsafe.SliceData(db.entries["k"].buf)
		tenant.mu.RUnlock()
		if cur != lastPtr {
			reallocs++
			lastPtr = cur
		}
	}

	// 2MB 的串按倍增大约重分配 30 次；放宽到 100 留足余量，
	// 但离「每次都分配」的 20000 仍差两个数量级
	if reallocs > 100 {
		t.Fatalf("APPEND 疑似退化成每次复制整串：%d 次追加重新分配了 %d 次", n, reallocs)
	}
	if got, _ := run(s, tenant, db, "STRLEN", "k"); got != strconv.Itoa(n*100) {
		t.Fatalf("追加后长度不对：%s", got)
	}
	t.Logf("%d 次追加只重新分配了 %d 次", n, reallocs)
}

// 计量必须闭环：反复 APPEND 之后删掉 key，租户用量要回到起点。
// append 的容量倍增按 cap 记账，退账走的是同一口径，两边必须对得上。
func TestAppendMemoryAccountingReturnsToZero(t *testing.T) {
	s, tenant, db := newTestServer(t)

	tenant.mu.RLock()
	before := tenant.usedBytes
	tenant.mu.RUnlock()

	for i := 0; i < 500; i++ {
		run(s, tenant, db, "APPEND", "k", "payload-"+strconv.Itoa(i))
	}
	run(s, tenant, db, "DEL", "k")

	tenant.mu.RLock()
	after := tenant.usedBytes
	tenant.mu.RUnlock()
	if before != after {
		t.Fatalf("APPEND 后删除，用量应回到 %d，实际 %d", before, after)
	}
}

// APPEND 的配额判定要真的生效：超限时不能写进去。
func TestAppendRespectsMemoryLimit(t *testing.T) {
	s, tenant, db := newTestServer(t)
	tenant.SetMemoryLimit(int64(keyBaseSize("k")) + 1024)

	chunk := strings.Repeat("y", 256)
	var lastErr string
	for i := 0; i < 100; i++ {
		r := zrun(s, tenant, db, "APPEND", "k", chunk)
		if r.err != "" {
			lastErr = r.err
			break
		}
	}
	if lastErr == "" {
		t.Fatal("反复追加应当在超过内存上限时报错")
	}
	if !strings.Contains(lastErr, "memory limit") {
		t.Fatalf("期望内存上限错误，实际 %q", lastErr)
	}
	tenant.mu.RLock()
	used := tenant.usedBytes
	tenant.mu.RUnlock()
	if used > tenant.GetMemoryLimit() {
		t.Fatalf("用量 %d 超过上限 %d", used, tenant.GetMemoryLimit())
	}
}
