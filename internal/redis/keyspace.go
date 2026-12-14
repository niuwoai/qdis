package redis

import (
	"runtime"
	"time"
	"unsafe"
)

// valueType 是 entry 内部使用的紧凑类型码。
//
// 此前 entry 直接保存 "string" / "hash" 等字符串，单个字段占 16 字节，
// 让 entry 从 64 字节跨进 80 字节的 allocator size class。百万 key 下，
// 光这个类型名就会多占约 16 MiB。对外仍由 String 返回 Redis 标准类型名，
// 持久化格式和 TYPE/SCAN 等协议响应不变。
type valueType uint8

// Redis 值类型，与 TYPE 命令返回值一一对应。
const (
	typeNone valueType = iota
	TypeString
	TypeHash
	TypeList
	TypeSet
	TypeZSet
	TypeStream
)

const (
	// tinyValueMaxBytes 覆盖状态码、小整数、短枚举等高重复值。更大的值即使
	// 重复，单次 map 查找与长期驻留的收益也不再稳定，直接保留原值。
	tinyValueMaxBytes = 16
	// tinyValueCacheLimit 把每个逻辑库最坏保留量限制在几 KiB 级别。
	// 超限后新种类不再进入缓存，已有热点仍可继续复用。
	tinyValueCacheLimit = 256
)

const (
	compactOrderMaxKeyLen  = 254
	compactOrderLongMarker = 255
)

func (typ valueType) String() string {
	switch typ {
	case TypeString:
		return "string"
	case TypeHash:
		return "hash"
	case TypeList:
		return "list"
	case TypeSet:
		return "set"
	case TypeZSet:
		return "zset"
	case TypeStream:
		return "stream"
	default:
		return "none"
	}
}

func parseValueType(raw string) valueType {
	switch raw {
	case "string":
		return TypeString
	case "hash":
		return TypeHash
	case "list":
		return TypeList
	case "set":
		return TypeSet
	case "zset":
		return TypeZSet
	case "stream":
		return TypeStream
	default:
		return typeNone
	}
}

// ErrMsgWrongType 是 Redis 对类型不匹配操作的标准错误响应。
// 客户端库（go-redis、Jedis、redis-py 等）会按 "WRONGTYPE" 前缀识别该错误，
// 因此必须逐字保持一致，不能改成自定义文案。
const ErrMsgWrongType = "WRONGTYPE Operation against a key holding the wrong kind of value"

// 通用 RESP 错误响应，文案与 Redis 保持一致。
const (
	errMsgSyntax      = "ERR syntax error"
	errMsgNotInteger  = "ERR value is not an integer or out of range"
	errMsgMemoryLimit = "ERR memory limit exceeded"
)

// wrongTypeUnsafe 报告 key 是否已存在且类型与 want 不符。
// key 不存在时返回 false（可以创建）。调用方必须已持有 tenant 读锁或写锁。
func (db *RedisDB) wrongTypeUnsafe(key string, want valueType) bool {
	e, ok := db.entries[key]
	return ok && e.valueType() != want
}

// expireIfNeededUnsafe 惰性过期：key 已过期则删除并返回 true。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) expireIfNeededUnsafe(key string) bool {
	if db.keyExpiredNowUnsafe(key) && db.deleteKeyUnsafe(key) {
		db.tenant.expiredKeys.Add(1)
		db.tenant.watch.touch(db.index, []string{key})
		return true
	}
	return false
}

// setKeyTypeUnsafe 登记 key 及其类型，并维护 SCAN 游标所需的迭代顺序索引。
// 所有新增 key 都必须经由此函数写入 db.keys，否则 SCAN 会漏掉该 key。
// 调用方必须已持有 tenant 写锁。
// 返回条目指针，值的写入由调用方直接在条目上完成。
func (db *RedisDB) setKeyTypeUnsafe(key string, typ valueType) *entry {
	e, exists := db.entries[key]
	if !exists {
		e = newEntry(len(db.order), typ, currentLRUClock())
		db.appendOrderKeyUnsafe(key)
		db.entries[key] = e
		// key 的固定成本在这里一次性计入，命令实现只负责值的增量。
		// 收费点集中，才不会出现「建 key 时漏记、删 key 时照退」的漂移。
		db.tenant.usedBytes += keyBaseSize(key)
	}
	if !exists || e.valueType() != typ {
		db.signalStream(key)
	}
	e.setType(typ)
	return e
}

// appendOrderKeyUnsafe 把 key 的 backing 指针与长度写入紧凑迭代索引。
//
// order 使用 *byte 而不是 uintptr，因此 GC 会把它当作真实指针扫描；随后
// entries map 也会持有完整 string。KeepAlive 进一步把“取出 data pointer”
// 到“索引完成写入”之间的生命周期写成显式约束，避免未来重排代码后悬空。
func (db *RedisDB) appendOrderKeyUnsafe(key string) {
	pos := len(db.order)
	if len(db.orderKeyLens) != pos {
		panic("redis: compact order slices are out of sync")
	}
	if uint64(pos) > uint64(entryPositionMask) {
		panic("redis: per-DB key count exceeds compact entry position limit")
	}
	db.order = append(db.order, unsafe.StringData(key))
	if len(key) <= compactOrderMaxKeyLen {
		db.orderKeyLens = append(db.orderKeyLens, uint8(len(key)))
	} else {
		db.orderKeyLens = append(db.orderKeyLens, compactOrderLongMarker)
		if db.longOrderKeyLens == nil {
			db.longOrderKeyLens = make(map[int]int)
		}
		db.longOrderKeyLens[pos] = len(key)
	}
	runtime.KeepAlive(key)
}

// orderKeyUnsafe 从紧凑迭代索引还原 key。调用方必须持有 tenant 锁，且 pos
// 必须来自 [0,len(order))；entries map 同时持有该 key 的 backing。
func (db *RedisDB) orderKeyUnsafe(pos int) string {
	length := int(db.orderKeyLens[pos])
	if length == compactOrderLongMarker {
		var ok bool
		length, ok = db.longOrderKeyLens[pos]
		if !ok {
			panic("redis: compact order lost long key length")
		}
	}
	if length == 0 {
		return ""
	}
	return unsafe.String(db.order[pos], length)
}

// setOrderKeyUnsafe 原地下标换名，用于 RENAME 与尾元素填洞。
func (db *RedisDB) setOrderKeyUnsafe(pos int, key string) {
	if db.orderKeyLens[pos] == compactOrderLongMarker {
		delete(db.longOrderKeyLens, pos)
	}
	db.order[pos] = unsafe.StringData(key)
	if len(key) <= compactOrderMaxKeyLen {
		db.orderKeyLens[pos] = uint8(len(key))
	} else {
		db.orderKeyLens[pos] = compactOrderLongMarker
		if db.longOrderKeyLens == nil {
			db.longOrderKeyLens = make(map[int]int)
		}
		db.longOrderKeyLens[pos] = len(key)
	}
	runtime.KeepAlive(key)
}

// truncateOrderUnsafe 清除末槽中的指针和稀疏长度，再缩短两条平行切片。
// 先清指针很重要：order 若保留较大 capacity，尾槽不能继续钉住已删除 key。
func (db *RedisDB) truncateOrderUnsafe(last int) {
	db.order[last] = nil
	db.orderKeyLens[last] = 0
	delete(db.longOrderKeyLens, last)
	db.order = db.order[:last]
	db.orderKeyLens = db.orderKeyLens[:last]
	if len(db.longOrderKeyLens) == 0 {
		db.longOrderKeyLens = nil
	}
}

// newKeyBaseCharge 返回创建该 key 还需额外计入的固定成本；已存在则为 0。
// 命令做配额预检时要带上它，否则新建 key 的开销会绕过上限检查。
func (db *RedisDB) newKeyBaseCharge(key string) int64 {
	if _, exists := db.entries[key]; exists {
		return 0
	}
	return keyBaseSize(key)
}

// setTTLUnsafe 设置过期时间并计入其开销。
// 调用方必须已持有 tenant 写锁，且 key 必须已存在。
func (db *RedisDB) setTTLUnsafe(key string, at time.Time) {
	e, ok := db.entries[key]
	if !ok {
		return
	}
	if !e.hasTTL() {
		db.tenant.usedBytes += ttlOverheadBytes
		e.setHasTTL(true)
	}
	db.ttlKeys[key] = at.UnixNano()
}

// clearTTLUnsafe 清除过期时间并退还其开销。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) clearTTLUnsafe(key string) {
	if e, ok := db.entries[key]; ok && e.hasTTL() {
		e.setHasTTL(false)
		delete(db.ttlKeys, key)
		db.tenant.usedBytes -= ttlOverheadBytes
	}
}

// unlinkKeyOrderUnsafe 把 key 从迭代顺序索引中摘除。
// 采用「尾元素填洞」而非整体前移，保证删除是 O(1)。
// 调用方必须已持有 tenant 写锁。
// 下标直接取自条目自身；被移动的尾部 key 需要一次 map 查找来改写其 pos。
func (db *RedisDB) unlinkKeyOrderUnsafe(e *entry) {
	pos := e.position()
	last := len(db.order) - 1
	if pos < 0 || pos > last {
		return
	}
	if pos != last {
		moved := db.orderKeyUnsafe(last)
		db.setOrderKeyUnsafe(pos, moved)
		if me, ok := db.entries[moved]; ok {
			me.setPosition(pos)
		}
	}
	db.truncateOrderUnsafe(last)
}

// dropEmptyCollectionUnsafe 在 hash/list/set/zset 被删空后清理 key 的元数据。
// 调用方必须已持有 tenant 写锁，且已从对应的值容器中移除该 key。
// 必须走这里而不是裸 delete(db.keys, key)：否则 TTL 记录和迭代索引会残留，
// 前者是内存泄漏，后者会让 SCAN 返回已不存在的 key。
func (db *RedisDB) dropEmptyCollectionUnsafe(key string) {
	e, exists := db.entries[key]
	if !exists {
		return
	}
	// 元素的开销已由调用方退还，这里退的是 key 自身的固定成本与 TTL 记录
	db.tenant.usedBytes -= keyBaseSize(key)
	if e.hasTTL() {
		delete(db.ttlKeys, key)
		db.tenant.usedBytes -= ttlOverheadBytes
	}
	delete(db.entries, key)
	db.unlinkKeyOrderUnsafe(e)
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
}

// writeStringEntryUnsafe 把 key 写成 string 值，已存在时原地覆盖。
//
// 原地覆盖不重建条目、不动迭代索引——这是单表模型相对「删旧建新」省下的
// 主要开销：一次堆分配、若干 map 写、order 摘除与重挂。账务与删旧建新
// 严格等价：退旧值与 TTL 开销，charge 新值，key 底价原样保留。
//
// clearTTL 区分 Redis 的两类写：整值替换（SET/GETSET/MSET/BITOP）清掉原有
// TTL，原地改值（APPEND/SETRANGE/SETBIT/PFADD/PFMERGE）保留。别用这个函数，
// 用下面两个具名包装——名字本身就是调用点对语义的表态。
// 调用方必须已持有 tenant 写锁，且已完成配额检查。
func (db *RedisDB) writeStringEntryUnsafe(key, value string, clearTTL bool) error {
	// 整值替换一律换新 buffer，且按精确容量分配：既满足「已有字节不可改」
	// 的不变式，也让 cap 等于 len，计量口径与改造前完全一致。
	buf := exactBytes(value)
	if db.tenant.storageMode == StorageModeDiskKV {
		if err := db.tenant.diskKV.set(db.index, key, buf); err != nil {
			return err
		}
		buf = nil
	}
	db.replaceStringBufUnsafe(key, buf, clearTTL)
	return nil
}

// MSET 和 MSETNX 先整体提交磁盘，再统一更新类型、TTL 和账目。
func (db *RedisDB) setStringsUnsafe(values map[string]string) error {
	if db.tenant.storageMode == StorageModeDiskKV {
		if err := db.tenant.diskKV.setMany(db.index, values); err != nil {
			return err
		}
		for key := range values {
			db.replaceStringBufUnsafe(key, nil, true)
		}
		return nil
	}
	for key, value := range values {
		db.replaceStringBufUnsafe(key, exactBytes(db.canonicalTinyValueUnsafe(value)), true)
	}
	return nil
}

// canonicalTinyValueUnsafe 为整值写入复用高重复的小字符串 backing。
//
// 调用方必须持有 tenant 写锁。传入 value 是 dispatch 为本条命令复制的独立
// 字符串；命中时返回缓存里的旧字符串，让本次临时副本在命令结束后可被 GC。
// 未命中最多保留 tinyValueCacheLimit 种，避免唯一值 workload 反向放大内存。
func (db *RedisDB) canonicalTinyValueUnsafe(value string) string {
	if len(value) == 0 || len(value) > tinyValueMaxBytes {
		return value
	}
	if cached, ok := db.tinyValues[value]; ok {
		return cached
	}
	if len(db.tinyValues) >= tinyValueCacheLimit {
		return value
	}
	if db.tinyValues == nil {
		db.tinyValues = make(map[string]string)
	}
	db.tinyValues[value] = value
	return value
}

// canonicalTinyBytesUnsafe 是持久化恢复路径的 []byte 版本。value 的所有权已
// 移交给数据库，因此可以借成只读 string 做查表；返回切片始终收紧到
// cap==len，保证共享值第一次 APPEND 时一定重新分配。
func (db *RedisDB) canonicalTinyBytesUnsafe(value []byte) []byte {
	if len(value) == 0 || len(value) > tinyValueMaxBytes {
		return value
	}
	borrowed := unsafe.String(unsafe.SliceData(value), len(value))
	return exactBytes(db.canonicalTinyValueUnsafe(borrowed))
}

// exactBytes 把字符串的底层字节借成一个 cap 恰好等于 len 的切片。
//
// 为什么不复制：SET 是最热的写路径，而 value 本来就是 dispatch 从读缓冲里
// 拷出来的独立字符串，再拷一遍纯属浪费。实测多这一次复制会让 SET 慢
// 14%~45%——为了修 APPEND 而拖慢 SET 是笔亏本买卖。
//
// 为什么安全，全靠 **cap 严格等于 len** 这一条：
//
//   - 字符串不可变，任何对已有字节的写入都是未定义行为；而 entry.buf 的
//     不变式第 1 条已经规定「已有字节不可改」，唯一允许的原地操作是 append。
//   - cap 等于 len 时，append 必然触发重新分配，写入的是新申请的内存，
//     绝不会碰到字符串那块。第一次 APPEND 之后 buf 就是自有内存了，
//     之后的追加才在原地增长。
//
// 也不能图省事写 []byte(s)：那条转换会把容量向上取到 Go 的 size class
// （3 字节的串 cap 是 8），既破坏上面的安全前提，又让按 cap 记的存储成本
// 与按 len 预估的配额对不上，账面持续漂移。
func exactBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// replaceStringBufUnsafe 只更新内存。磁盘模式必须先完成写入，且传入 nil。
func (db *RedisDB) replaceStringBufUnsafe(key string, buf []byte, clearTTL bool) {
	if e, ok := db.entries[key]; ok {
		db.tenant.usedBytes -= db.estimateEntryMemoryUnsafe(key, e) - keyBaseSize(key)
		hadTTL := e.hasTTL()
		switch {
		case !hadTTL:
		case clearTTL:
			delete(db.ttlKeys, key)
			e.setHasTTL(false)
		default:
			// 上面按「含 TTL」整体退了账，保留 TTL 就得把这笔开销加回来
			db.tenant.usedBytes += ttlOverheadBytes
		}
		if e.valueType() == TypeStream {
			db.signalStream(key)
		}
		e.setType(TypeString)
		e.obj = nil
		e.buf = buf
		e.lru = currentLRUClock()
	} else {
		db.setKeyTypeUnsafe(key, TypeString).buf = buf
	}
	db.tenant.usedBytes += stringBufSize(buf)
}

// appendStringEntryUnsafe 在原 buffer 上向后追加，返回追加后的总长度。
//
// 这是**唯一**允许原地改动 entry.buf 的入口。它只写 len 之后的位置，
// 因此更早通过 stringBytes 拿到切片的读者不受影响——这正是 entry.buf
// 上不变式第 1 条要保住的东西。
// key 不存在或类型不符时由调用方先处理；这里假定已完成校验与配额检查。
func (db *RedisDB) appendStringEntryUnsafe(key, suffix string) (int, error) {
	if db.tenant.storageMode == StorageModeDiskKV {
		current, _ := db.stringVal(key)
		if err := db.tenant.StorageError(); err != nil {
			return 0, err
		}
		value := current + suffix
		return len(value), db.updateStringEntryUnsafe(key, value)
	}
	e, ok := db.entries[key]
	if !ok {
		// 首次写入：按精确大小建 buffer，与 SET 的口径一致
		db.replaceStringBufUnsafe(key, exactBytes(suffix), false)
		return len(suffix), nil
	}
	before := stringBufSize(e.buf)
	next := append(e.buf, suffix...)
	// 预检只要求容纳实际字节。若倍增的额外容量超额，则只保留精确容量。
	if cap(next) > cap(e.buf) && db.tenant.usedBytes+stringBufSize(next)-before > db.tenant.GetMemoryLimit() {
		tight := make([]byte, len(next))
		copy(tight, next)
		next = tight
	}
	e.buf = next
	e.lru = currentLRUClock()
	// 按 cap 计量：append 的倍增会真的占住那么多内存，只记 len 会让
	// 「反复追加」的租户悄悄突破配额
	db.tenant.usedBytes += stringBufSize(e.buf) - before
	return len(e.buf), nil
}

// setStringEntryUnsafe 用于整值替换：与 Redis 一致地清掉原有 TTL
// （KEEPTTL/EX 由调用方随后重设）。
func (db *RedisDB) setStringEntryUnsafe(key, value string) error {
	if db.tenant.storageMode == StorageModeMemory {
		value = db.canonicalTinyValueUnsafe(value)
	}
	return db.writeStringEntryUnsafe(key, value, true)
}

// updateStringEntryUnsafe 用于原地改值：保留原有 TTL。
//
// 这条区分不是细节——SETEX 一个会话 key 之后再 APPEND，若 TTL 被抹掉，
// 这个 key 就永生了，且没有任何报错。
func (db *RedisDB) updateStringEntryUnsafe(key, value string) error {
	return db.writeStringEntryUnsafe(key, value, false)
}

// matchGlobPattern 按 Redis glob 语义匹配：* 任意序列、? 单字符、[...] 字符类、\ 转义。
// pattern 为 "*" 时快速返回，这是 KEYS/SCAN 最常见的调用形式。
func matchGlobPattern(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	return globMatch(pattern, 0, s, 0)
}

func globMatch(pattern string, pi int, s string, si int) bool {
	for pi < len(pattern) {
		switch pattern[pi] {
		case '*':
			// 折叠连续的 *，避免退化成指数级回溯
			for pi < len(pattern) && pattern[pi] == '*' {
				pi++
			}
			if pi >= len(pattern) {
				return true
			}
			for ; si <= len(s); si++ {
				if globMatch(pattern, pi, s, si) {
					return true
				}
			}
			return false

		case '?':
			if si >= len(s) {
				return false
			}
			pi++
			si++

		case '[':
			if si >= len(s) {
				return false
			}
			next, matched := globMatchClass(pattern, pi, s[si])
			if !matched {
				return false
			}
			pi = next
			si++

		case '\\':
			// 反斜杠转义下一个字符；位于末尾时按字面量处理
			if pi+1 < len(pattern) {
				pi++
			}
			if si >= len(s) || pattern[pi] != s[si] {
				return false
			}
			pi++
			si++

		default:
			if si >= len(s) || pattern[pi] != s[si] {
				return false
			}
			pi++
			si++
		}
	}
	return si == len(s)
}

// globMatchClass 处理 [abc]、[^abc]、[a-z] 形式的字符类，
// 返回字符类结束后的 pattern 下标以及是否匹配 c。
func globMatchClass(pattern string, pi int, c byte) (int, bool) {
	pi++ // 跳过 '['
	negate := false
	if pi < len(pattern) && pattern[pi] == '^' {
		negate = true
		pi++
	}

	matched := false
	for pi < len(pattern) && pattern[pi] != ']' {
		switch {
		case pattern[pi] == '\\' && pi+1 < len(pattern):
			pi++
			if pattern[pi] == c {
				matched = true
			}
			pi++
		case pi+2 < len(pattern) && pattern[pi+1] == '-' && pattern[pi+2] != ']':
			lo, hi := pattern[pi], pattern[pi+2]
			if lo > hi {
				lo, hi = hi, lo
			}
			if c >= lo && c <= hi {
				matched = true
			}
			pi += 3
		default:
			if pattern[pi] == c {
				matched = true
			}
			pi++
		}
	}
	if pi < len(pattern) {
		pi++ // 跳过 ']'
	}

	if negate {
		return pi, !matched
	}
	return pi, matched
}
