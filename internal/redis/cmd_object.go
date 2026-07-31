package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// OBJECT ENCODING / REFCOUNT / IDLETIME / FREQ / HELP。
//
// 关于 ENCODING 的一个明确取舍：返回的是 Redis 的编码名（listpack / hashtable /
// skiplist / intset / embstr …），但**我们的内部结构与 Redis 并不相同**——
// 列表是环形缓冲、集合与哈希是 Go map、有序集合是 map 加 btree。
//
// 之所以仍报 Redis 的名字：这个项目的定位是协议层的替代品，客户端库与从
// Redis 移植过来的测试会按这些名字分支。返回 "ringbuffer" 之类的自造名字
// 会让它们直接失败，而返回 Redis 的名字至少保留了这个字段真正的信息量
// ——「这个集合是紧凑的小对象，还是展开的大对象」。
//
// 门限取 Redis 的默认配置（hash 512 条 / set 与 zset 128 条 / 单值 64 字节）。
// 列表是唯一对不齐的：Redis 按 8KB 的字节门限切分，我们按条目数近似，
// 因此在 8KB 附近的列表上两边可能给出不同的答案。README 里有记录。

const (
	// Redis 默认的编码门限
	hashMaxListpackEntries = 512
	setMaxListpackEntries  = 128
	setMaxIntsetEntries    = 512
	zsetMaxListpackEntries = 128
	// listMaxListpackBytes 对应 Redis 的 list-max-listpack-size = -2，
	// 即每个 listpack 节点 8KB。列表**不受** 64 字节的单值门限约束，
	// 只看总字节数：实测 1000 个 4 字节元素仍是 listpack，
	// 而单个 9KB 元素就已经是 quicklist。
	listMaxListpackBytes = 8192
	maxListpackValueLen  = 64
	// embstrMaxLen 是 Redis 里 embstr 与 raw 的分界
	embstrMaxLen = 44
)

// isIntegerString 判断字符串是否是 Redis 会按整数编码的形式。
func isIntegerString(s string) bool {
	if len(s) == 0 || len(s) > 20 {
		return false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return false
	}
	// "007" 这类前导零的形式 Redis 不按整数编码：它转回字符串就不是原值了
	return strconv.FormatInt(v, 10) == s
}

// objectEncodingUnsafe 返回 key 的编码名。调用方必须已持有 tenant 锁。
func objectEncodingUnsafe(db *RedisDB, key string) (string, bool) {
	e, ok := db.entries[key]
	if !ok {
		return "", false
	}
	switch e.valueType() {
	case TypeString:
		value, _ := db.stringBytes(key)
		switch {
		case isIntegerString(string(value)):
			return "int", true
		case len(value) <= embstrMaxLen:
			return "embstr", true
		default:
			return "raw", true
		}

	case TypeList:
		// 按总字节数判定，与 Redis 的 8KB 节点门限对齐。
		// 每条加 11 字节近似 listpack 的条目头开销——这是近似，
		// 恰好卡在 8KB 边界的列表两边可能给出不同答案，README 有记录。
		l := e.obj.(*List)
		total := 0
		l.Each(func(v string) bool {
			total += len(v) + 11
			return total <= listMaxListpackBytes
		})
		if total > listMaxListpackBytes {
			return "quicklist", true
		}
		return "listpack", true

	case TypeSet:
		m := e.obj.(map[string]struct{})
		allInt := true
		tooLong := false
		for member := range m {
			if !isIntegerString(member) {
				allInt = false
			}
			if len(member) > maxListpackValueLen {
				tooLong = true
			}
		}
		switch {
		case allInt && len(m) <= setMaxIntsetEntries:
			return "intset", true
		case !tooLong && len(m) <= setMaxListpackEntries:
			return "listpack", true
		default:
			return "hashtable", true
		}

	case TypeHash:
		m := e.obj.(map[string]string)
		if len(m) > hashMaxListpackEntries {
			return "hashtable", true
		}
		for f, v := range m {
			if len(f) > maxListpackValueLen || len(v) > maxListpackValueLen {
				return "hashtable", true
			}
		}
		return "listpack", true

	case TypeZSet:
		z := e.obj.(*SortedSet)
		if z.Len() > zsetMaxListpackEntries {
			return "skiplist", true
		}
		tooLong := false
		z.Each(func(member string, _ float64) bool {
			if len(member) > maxListpackValueLen {
				tooLong = true
				return false
			}
			return true
		})
		if tooLong {
			return "skiplist", true
		}
		return "listpack", true

	case TypeStream:
		return "stream", true
	}
	return "", false
}

// cmdObject 处理 OBJECT 子命令。
func (s *Server) cmdObject(conn redcon.Conn, tenant *TenantStore, db *RedisDB, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("OBJECT"))
		return
	}
	sub := args[0]

	if equalsIgnoreCase(sub, "HELP") {
		writeSimpleHelp(conn, "OBJECT", []string{
			"ENCODING <key>",
			"    Return the kind of internal representation used in order to store the value associated with a key.",
			"FREQ <key>",
			"    Return the access frequency index of the key. The returned integer is proportional to the logarithm of the real access frequency.",
			"IDLETIME <key>",
			"    Return the idle time of the key, that is the approximated number of seconds elapsed since the last access to the key.",
			"REFCOUNT <key>",
			"    Return the number of references of the value associated with the key.",
		})
		return
	}
	known := equalsIgnoreCase(sub, "ENCODING") || equalsIgnoreCase(sub, "REFCOUNT") ||
		equalsIgnoreCase(sub, "IDLETIME") || equalsIgnoreCase(sub, "FREQ")
	if !known {
		conn.WriteError(errUnknownSubcommand(sub, "OBJECT"))
		return
	}
	if len(args) != 2 {
		// Redis 的参数个数报错精确到子命令，形如 'object|encoding'
		conn.WriteError(errWrongArgs("OBJECT|" + sub))
		return
	}
	key := args[1]

	tenant.mu.RLock()
	defer tenant.mu.RUnlock()
	// key 不存在时返回 nil 而不是报错——实测如此，与文档写的不一样
	if db.keyExpiredNowUnsafe(key) {
		conn.WriteNull()
		return
	}
	e, exists := db.entries[key]
	if !exists {
		conn.WriteNull()
		return
	}

	switch {
	case equalsIgnoreCase(sub, "ENCODING"):
		enc, ok := objectEncodingUnsafe(db, key)
		if !ok {
			conn.WriteNull()
			return
		}
		conn.WriteBulkString(enc)

	case equalsIgnoreCase(sub, "REFCOUNT"):
		// 我们没有共享对象池，每个值只有一个引用
		conn.WriteInt(1)

	case equalsIgnoreCase(sub, "IDLETIME"):
		// Redis 在 LFU 策略下这条会报错；我们不支持 LFU，因此没有那个分支
		conn.WriteInt64(int64(lruIdleSeconds(e.lru)))

	case equalsIgnoreCase(sub, "FREQ"):
		// 我们不支持 LFU，因此这条命令恒定报错——与 Redis 在非 LFU 策略下一致
		conn.WriteError("ERR An LFU maxmemory policy is not selected, access frequency not tracked. " +
			"Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.")

	}
}

// lowerASCII 把子命令名转成小写，用于拼错误信息里的 'object|encoding'。
func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

// lruIdleSeconds 把 LRU 时钟差换算成秒。
//
// 注意：只有在 LRU 类淘汰策略下读命令才会刷新 e.lru（这是为了让默认的
// noeviction 策略不为此付出代价）。其余策略下这个值反映的是「距上次**写入**
// 多久」而不是「距上次访问多久」，README 里有说明。
func lruIdleSeconds(entryClock uint32) uint32 {
	now := currentLRUClock()
	if now < entryClock {
		return 0
	}
	// 时钟单位是 0.1 秒
	return (now - entryClock) / 10
}

// errWrongArgs 生成参数个数错误。
//
// Redis 用的是**注册名**，一律小写；子命令写成 `parent|sub`（竖线，不是空格）。
// 我们内部到处用大写命令名，直接拼进去会与真 Redis 差一个大小写——
// 客户端库里按错误串做分支的并不少见，所以统一在这里转小写。
func errWrongArgs(name string) string {
	return "ERR wrong number of arguments for '" + lowerASCII(name) + "' command"
}

// errUnknownSubcommand 生成未知子命令错误。父命令名大写，子命令原样回显。
func errUnknownSubcommand(sub, parent string) string {
	return "ERR unknown subcommand '" + sub + "'. Try " + parent + " HELP."
}
