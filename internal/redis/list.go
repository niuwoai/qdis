package redis

// List 是列表类型的底层结构：基于环形缓冲的双端队列。
//
// 此前列表就是一个 []string，两端操作各有各的毛病：
//
//   - LPUSH 每次都要 make 一个新切片再把旧内容拷进去。10 万元素的列表单次
//     LPUSH 实测 2.7 毫秒，建队列的过程整体退化成 O(N²)。
//   - LPOP 用 list = list[1:]。切片头部前移不会释放底层数组，被弹出的字符串
//     一直被数组槽位引用着，队列场景下内存只涨不落。
//
// 环形缓冲让两端的写入与弹出都是 O(1) 摊还，按下标访问仍是 O(1)；
// 弹出时显式清空槽位，字符串才能真正被回收。
type List struct {
	buf  []string
	head int // 第一个元素在 buf 中的下标
	size int
}

const (
	// listMinCapacity 是环形缓冲的最小容量，避免小列表频繁扩容
	listMinCapacity = 8
	// listShrinkRatio 当容量超过元素数的这个倍数时收缩，避免峰值过后长期占着大数组
	listShrinkRatio = 4
)

// NewList 创建空列表。
func NewList() *List {
	return &List{}
}

// ListFromSlice 由切片构造列表，用于持久化恢复。
func ListFromSlice(values []string) *List {
	l := &List{}
	l.PushBack(values...)
	return l
}

// Len 返回元素数量。
func (l *List) Len() int {
	if l == nil {
		return 0
	}
	return l.size
}

// index 把逻辑下标换算成 buf 中的物理下标。调用方需保证 0 <= i < size。
func (l *List) index(i int) int {
	return (l.head + i) % len(l.buf)
}

// ensure 保证还能再放下 n 个元素。
func (l *List) ensure(n int) {
	if l.size+n <= len(l.buf) {
		return
	}
	newCap := len(l.buf) * 2
	if newCap < listMinCapacity {
		newCap = listMinCapacity
	}
	for newCap < l.size+n {
		newCap *= 2
	}
	l.reallocate(newCap)
}

// shrink 在元素数远小于容量时收缩，避免峰值过后长期占着大数组。
func (l *List) shrink() {
	if len(l.buf) <= listMinCapacity || l.size*listShrinkRatio > len(l.buf) {
		return
	}
	newCap := len(l.buf) / 2
	if newCap < listMinCapacity {
		newCap = listMinCapacity
	}
	l.reallocate(newCap)
}

// reallocate 把元素按逻辑顺序搬进新容量的缓冲区，head 归零。
func (l *List) reallocate(newCap int) {
	buf := make([]string, newCap)
	for i := 0; i < l.size; i++ {
		buf[i] = l.buf[l.index(i)]
	}
	l.buf = buf
	l.head = 0
}

// PushFront 从头部依次插入，等价于 Redis 的 LPUSH（后写的排在更前面）。
func (l *List) PushFront(values ...string) {
	l.ensure(len(values))
	for _, v := range values {
		l.head = (l.head - 1 + len(l.buf)) % len(l.buf)
		l.buf[l.head] = v
		l.size++
	}
}

// PushBack 从尾部依次追加，等价于 Redis 的 RPUSH。
func (l *List) PushBack(values ...string) {
	if len(values) == 0 {
		return
	}
	l.ensure(len(values))
	for _, v := range values {
		l.buf[l.index(l.size)] = v
		l.size++
	}
}

// PopFront 弹出头部元素。
func (l *List) PopFront() (string, bool) {
	if l.size == 0 {
		return "", false
	}
	pos := l.head
	v := l.buf[pos]
	l.buf[pos] = "" // 清空槽位，否则字符串会被底层数组一直引用住
	l.head = (l.head + 1) % len(l.buf)
	l.size--
	l.shrink()
	return v, true
}

// PopBack 弹出尾部元素。
func (l *List) PopBack() (string, bool) {
	if l.size == 0 {
		return "", false
	}
	pos := l.index(l.size - 1)
	v := l.buf[pos]
	l.buf[pos] = ""
	l.size--
	l.shrink()
	return v, true
}

// At 返回下标处的元素，支持 Redis 的负数下标。
func (l *List) At(i int) (string, bool) {
	if l == nil {
		return "", false
	}
	if i < 0 {
		i += l.size
	}
	if i < 0 || i >= l.size {
		return "", false
	}
	return l.buf[l.index(i)], true
}

// Set 覆盖下标处的元素，支持负数下标；下标越界返回 false。
func (l *List) Set(i int, value string) bool {
	if i < 0 {
		i += l.size
	}
	if i < 0 || i >= l.size {
		return false
	}
	l.buf[l.index(i)] = value
	return true
}

// normalizeRange 把 Redis 的负数下标归一到 [0, size) 的闭区间。
// ok=false 表示区间为空。
func (l *List) normalizeRange(start, stop int) (int, int, bool) {
	return normalizeRankRange(start, stop, l.size)
}

// Range 返回下标区间内的元素副本。
func (l *List) Range(start, stop int) []string {
	if l == nil {
		return nil
	}
	start, stop, ok := l.normalizeRange(start, stop)
	if !ok {
		return nil
	}
	out := make([]string, 0, stop-start+1)
	for i := start; i <= stop; i++ {
		out = append(out, l.buf[l.index(i)])
	}
	return out
}

// Trim 只保留下标区间内的元素，区间为空则清空整个列表。
func (l *List) Trim(start, stop int) {
	start, stop, ok := l.normalizeRange(start, stop)
	if !ok {
		l.buf = nil
		l.head = 0
		l.size = 0
		return
	}
	kept := make([]string, stop-start+1)
	for i := start; i <= stop; i++ {
		kept[i-start] = l.buf[l.index(i)]
	}
	l.buf = kept
	l.head = 0
	l.size = len(kept)
}

// Remove 删除与 value 相等的元素，语义同 Redis 的 LREM：
// count > 0 从头部起删除至多 count 个，count < 0 从尾部起，count == 0 删除全部。
// 返回实际删除数量。
func (l *List) Remove(count int, value string) int {
	if l.size == 0 {
		return 0
	}

	limit := count
	fromTail := false
	if count < 0 {
		limit = -count
		fromTail = true
	}

	keep := make([]string, 0, l.size)
	removed := 0

	if fromTail {
		// 从尾部反向扫描，命中即删；剩余元素维持原有相对顺序
		for i := l.size - 1; i >= 0; i-- {
			v := l.buf[l.index(i)]
			if v == value && removed < limit {
				removed++
				continue
			}
			keep = append(keep, v)
		}
		// 反向收集完要再翻转回来
		for i, j := 0, len(keep)-1; i < j; i, j = i+1, j-1 {
			keep[i], keep[j] = keep[j], keep[i]
		}
	} else {
		for i := 0; i < l.size; i++ {
			v := l.buf[l.index(i)]
			if v == value && (count == 0 || removed < limit) {
				removed++
				continue
			}
			keep = append(keep, v)
		}
	}

	if removed == 0 {
		return 0
	}
	l.buf = keep
	l.head = 0
	l.size = len(keep)
	return removed
}

// Insert 在 pivot 之前或之后插入 value。
// 返回插入后的长度；pivot 不存在时返回 -1。
func (l *List) Insert(before bool, pivot, value string) int {
	pos := -1
	for i := 0; i < l.size; i++ {
		if l.buf[l.index(i)] == pivot {
			pos = i
			break
		}
	}
	if pos < 0 {
		return -1
	}
	if !before {
		pos++
	}

	next := make([]string, 0, l.size+1)
	for i := 0; i < pos; i++ {
		next = append(next, l.buf[l.index(i)])
	}
	next = append(next, value)
	for i := pos; i < l.size; i++ {
		next = append(next, l.buf[l.index(i)])
	}

	l.buf = next
	l.head = 0
	l.size = len(next)
	return l.size
}

// Positions 实现 LPOS 的查找：返回匹配 value 的下标列表。
// rank 为正表示从头部第 rank 个匹配开始（1 起），为负表示从尾部开始；
// count 为需要的匹配数量，0 表示全部；maxlen 限制最多比较多少个元素，0 表示不限。
func (l *List) Positions(value string, rank, count, maxlen int) []int {
	if l == nil || l.size == 0 || rank == 0 {
		return nil
	}

	reverse := rank < 0
	skip := rank - 1
	if reverse {
		skip = -rank - 1
	}

	var out []int
	compared := 0
	visit := func(i int) bool {
		compared++
		if l.buf[l.index(i)] == value {
			if skip > 0 {
				skip--
			} else {
				out = append(out, i)
				if count > 0 && len(out) >= count {
					return false
				}
			}
		}
		return maxlen <= 0 || compared < maxlen
	}

	if reverse {
		for i := l.size - 1; i >= 0; i-- {
			if !visit(i) {
				break
			}
		}
	} else {
		for i := 0; i < l.size; i++ {
			if !visit(i) {
				break
			}
		}
	}
	return out
}

// ToSlice 导出成切片副本，供持久化与内存估算使用。
// Each 按序遍历全部元素，返回 false 可提前终止。
// 相比 ToSlice 不产生额外分配，适合内存计量这类热路径上的求和。
func (l *List) Each(fn func(value string) bool) {
	for i := 0; i < l.size; i++ {
		if !fn(l.buf[(l.head+i)%len(l.buf)]) {
			return
		}
	}
}

func (l *List) ToSlice() []string {
	if l == nil {
		return nil
	}
	out := make([]string, l.size)
	for i := 0; i < l.size; i++ {
		out[i] = l.buf[l.index(i)]
	}
	return out
}
