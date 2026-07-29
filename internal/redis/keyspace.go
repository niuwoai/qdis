package redis

import (
	"time"
)

// Redis 值类型名，与 TYPE 命令返回值一致。
const (
	TypeString = "string"
	TypeHash   = "hash"
	TypeList   = "list"
	TypeSet    = "set"
	TypeZSet   = "zset"
	TypeStream = "stream"
)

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
func (db *RedisDB) wrongTypeUnsafe(key, want string) bool {
	e, ok := db.entries[key]
	return ok && e.typ != want
}

// expireIfNeededUnsafe 惰性过期：key 已过期则删除并返回 true。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) expireIfNeededUnsafe(key string) bool {
	if db.keyExpiredNowUnsafe(key) {
		db.deleteKeyUnsafe(key)
		db.tenant.expiredKeys.Add(1)
		return true
	}
	return false
}

// setKeyTypeUnsafe 登记 key 及其类型，并维护 SCAN 游标所需的迭代顺序索引。
// 所有新增 key 都必须经由此函数写入 db.keys，否则 SCAN 会漏掉该 key。
// 调用方必须已持有 tenant 写锁。
// 返回条目指针，值的写入由调用方直接在条目上完成。
func (db *RedisDB) setKeyTypeUnsafe(key, typ string) *entry {
	e, exists := db.entries[key]
	if !exists {
		e = &entry{pos: int32(len(db.order)), lru: currentLRUClock()}
		db.order = append(db.order, key)
		db.entries[key] = e
		// key 的固定成本在这里一次性计入，命令实现只负责值的增量。
		// 收费点集中，才不会出现「建 key 时漏记、删 key 时照退」的漂移。
		db.tenant.usedBytes += keyBaseSize(key)
	}
	e.typ = typ
	return e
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
	if e.expireAt == 0 {
		db.tenant.usedBytes += ttlOverheadBytes
		db.ttlKeys[key] = struct{}{}
	}
	e.expireAt = at.UnixNano()
}

// clearTTLUnsafe 清除过期时间并退还其开销。
// 调用方必须已持有 tenant 写锁。
func (db *RedisDB) clearTTLUnsafe(key string) {
	if e, ok := db.entries[key]; ok && e.expireAt != 0 {
		e.expireAt = 0
		delete(db.ttlKeys, key)
		db.tenant.usedBytes -= ttlOverheadBytes
	}
}

// unlinkKeyOrderUnsafe 把 key 从迭代顺序索引中摘除。
// 采用「尾元素填洞」而非整体前移，保证删除是 O(1)。
// 调用方必须已持有 tenant 写锁。
// 下标直接取自条目自身；被移动的尾部 key 需要一次 map 查找来改写其 pos。
func (db *RedisDB) unlinkKeyOrderUnsafe(e *entry) {
	pos := int(e.pos)
	last := len(db.order) - 1
	if pos < 0 || pos > last {
		return
	}
	if pos != last {
		moved := db.order[last]
		db.order[pos] = moved
		if me, ok := db.entries[moved]; ok {
			me.pos = int32(pos)
		}
	}
	db.order[last] = ""
	db.order = db.order[:last]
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
	if e.expireAt != 0 {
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
func (db *RedisDB) writeStringEntryUnsafe(key, value string, clearTTL bool) {
	if e, ok := db.entries[key]; ok {
		db.tenant.usedBytes -= db.estimateEntryMemoryUnsafe(key, e) - keyBaseSize(key)
		switch {
		case e.expireAt == 0:
		case clearTTL:
			delete(db.ttlKeys, key)
			e.expireAt = 0
		default:
			// 上面按「含 TTL」整体退了账，保留 TTL 就得把这笔开销加回来
			db.tenant.usedBytes += ttlOverheadBytes
		}
		e.typ = TypeString
		e.obj = nil
		e.str = value
		e.lru = currentLRUClock()
	} else {
		db.setKeyTypeUnsafe(key, TypeString).str = value
	}
	db.tenant.usedBytes += stringValueSize(value)
}

// setStringEntryUnsafe 用于整值替换：与 Redis 一致地清掉原有 TTL
// （KEEPTTL/EX 由调用方随后重设）。
func (db *RedisDB) setStringEntryUnsafe(key, value string) {
	db.writeStringEntryUnsafe(key, value, true)
}

// updateStringEntryUnsafe 用于原地改值：保留原有 TTL。
//
// 这条区分不是细节——SETEX 一个会话 key 之后再 APPEND，若 TTL 被抹掉，
// 这个 key 就永生了，且没有任何报错。
func (db *RedisDB) updateStringEntryUnsafe(key, value string) {
	db.writeStringEntryUnsafe(key, value, false)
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
