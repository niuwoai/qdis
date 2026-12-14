package redis

import (
	"slices"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// Redis 的位置从命令名 (0) 开始。range 的非负 last 相对首键，负数相对尾部。
// keynum 的 index 指向计数参数。所有已支持的 keynum 都紧跟连续的键。
// 此表描述客户端需要路由的所有键，与仅用于 WATCH 失效的 commandSpec.keys 独立。
type commandKeySpec struct {
	flags   string
	index   int
	keyword string
	last    int
	step    int
	limit   int
	counted bool
	unknown bool
}

const (
	keyRead      = "RO access"
	keyOverwrite = "OW update"
	keyUpdate    = "RW update"
	keyModify    = "RW access update"
	keyInsert    = "RW insert"
	keyPop       = "RW access delete"
)

func discoveryKeySpecs(name string, write bool) []commandKeySpec {
	one := func(index int, flags string) commandKeySpec {
		return commandKeySpec{index: index, step: 1, flags: flags}
	}
	rest := func(index int, flags string) commandKeySpec {
		return commandKeySpec{index: index, last: -1, step: 1, flags: flags}
	}
	counted := func(index int, flags string) commandKeySpec {
		return commandKeySpec{index: index, counted: true, step: 1, flags: flags}
	}
	parent, sub, child := strings.Cut(name, "|")
	if child {
		if sub == "HELP" {
			return nil
		}
		switch parent {
		case "OBJECT", "XINFO":
			return []commandKeySpec{one(2, keyRead)}
		case "XGROUP":
			return []commandKeySpec{one(2, keyUpdate)}
		}
		return nil
	}
	switch name {
	case "PING", "AUTH", "QUIT", "SELECT", "MULTI", "EXEC", "DISCARD", "UNWATCH", "ECHO", "HELLO", "ROLE",
		"RANDOMKEY", "FLUSHDB", "FLUSHALL", "KEYS", "SCAN", "DBSIZE", "TIME", "INFO", "PUBLISH", "SUBSCRIBE",
		"UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PUBSUB", "SCRIPT", "CLIENT", "CONFIG", "COMMAND", "OBJECT", "XGROUP", "XINFO":
		return nil
	case "MSET", "MSETNX":
		keys := rest(1, keyOverwrite)
		if name == "MSETNX" {
			keys.flags = "OW insert"
		}
		keys.step = 2
		return []commandKeySpec{keys}
	case "MGET", "SINTER", "SUNION", "SDIFF", "PFCOUNT":
		return []commandKeySpec{rest(1, keyRead)}
	case "EXISTS", "TOUCH", "WATCH":
		return []commandKeySpec{rest(1, "RO")}
	case "DEL", "UNLINK":
		return []commandKeySpec{rest(1, "RM delete")}
	case "COPY":
		return []commandKeySpec{one(1, keyRead), one(2, keyOverwrite)}
	case "RENAME", "RENAMENX":
		return []commandKeySpec{one(1, keyPop), one(2, keyOverwrite)}
	case "LCS":
		return []commandKeySpec{{index: 1, last: 1, step: 1, flags: keyRead}}
	case "SMOVE", "LMOVE", "BLMOVE", "RPOPLPUSH", "BRPOPLPUSH":
		return []commandKeySpec{one(1, keyPop), one(2, keyInsert)}
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
		return []commandKeySpec{{index: 1, last: -2, step: 1, flags: keyPop}}
	case "LMPOP", "ZMPOP":
		return []commandKeySpec{counted(1, keyPop)}
	case "BLMPOP", "BZMPOP":
		return []commandKeySpec{counted(2, keyPop)}
	case "BITOP":
		return []commandKeySpec{one(2, keyOverwrite), rest(3, keyRead)}
	case "SINTERSTORE", "SDIFFSTORE", "SUNIONSTORE":
		return []commandKeySpec{one(1, keyOverwrite), rest(2, keyRead)}
	case "PFMERGE":
		return []commandKeySpec{one(1, keyModify), rest(2, keyRead)}
	case "ZRANGESTORE", "GEOSEARCHSTORE":
		return []commandKeySpec{one(1, keyOverwrite), one(2, keyRead)}
	case "ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD", "SINTERCARD":
		return []commandKeySpec{counted(1, keyRead)}
	case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
		return []commandKeySpec{one(1, keyOverwrite), counted(2, keyRead)}
	case "EVAL", "EVALSHA":
		return []commandKeySpec{counted(2, keyModify)}
	case "EVAL_RO", "EVALSHA_RO":
		return []commandKeySpec{counted(2, keyRead)}
	case "XREAD", "XREADGROUP":
		streams := rest(1, keyRead)
		if name == "XREADGROUP" {
			streams.index, streams.flags = 4, keyModify // 跳过 GROUP、组名和消费者名。
		}
		streams.keyword, streams.limit = "STREAMS", 2
		return []commandKeySpec{streams}
	case "GEORADIUS", "GEORADIUSBYMEMBER":
		start := 6
		if name == "GEORADIUSBYMEMBER" {
			start = 5
		}
		return []commandKeySpec{one(1, keyRead),
			{index: start, keyword: "STORE", step: 1, flags: keyOverwrite},
			{index: start, keyword: "STOREDIST", step: 1, flags: keyOverwrite}}
	case "SORT", "SORT_RO":
		// BY/GET 模式中的键必须有实际数据才能确定，不能把模式或其参数误报为键。
		keys := []commandKeySpec{one(1, keyRead), {unknown: true, flags: keyRead}}
		if write {
			keys = append(keys, commandKeySpec{unknown: true, flags: keyOverwrite})
		}
		return keys
	case "SET":
		return []commandKeySpec{one(1, keyModify+" variable_flags")}
	case "SETNX":
		return []commandKeySpec{one(1, "OW insert")}
	case "SETEX", "PSETEX", "RESTORE":
		return []commandKeySpec{one(1, keyOverwrite)}
	case "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "SADD", "XADD", "LINSERT", "HSETNX":
		return []commandKeySpec{one(1, keyInsert)}
	case "LPOP", "RPOP", "SPOP", "ZPOPMIN", "ZPOPMAX", "GETDEL", "MOVE":
		return []commandKeySpec{one(1, keyPop)}
	case "HDEL", "SREM", "ZREM", "ZREMRANGEBYLEX", "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "XDEL", "XTRIM", "LTRIM", "LREM":
		return []commandKeySpec{one(1, "RW delete")}
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST", "HSET", "HMSET", "LSET", "ZADD", "GEOADD", "XSETID", "XACK":
		return []commandKeySpec{one(1, keyUpdate)}
	case "TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME", "TYPE":
		return []commandKeySpec{one(1, "RO")}
	}
	if write {
		return []commandKeySpec{one(1, keyModify)}
	}
	return []commandKeySpec{one(1, keyRead)}
}

// 旧客户端只能表达第一个连续的静态区间，动态部分由 movablekeys 标志提示。
func (m *commandMeta) legacyKeyPositions() (first, last, step int) {
	for _, k := range m.keys {
		if k.unknown || k.keyword != "" || k.counted {
			break
		}
		if first == 0 {
			first, step = k.index, k.step
		} else if k.index != last+step || k.step != step {
			break
		}
		last = k.last
		if last < 0 {
			break
		}
		last += k.index
	}
	return first, last, step
}

// 只在解析成功后写响应。每段借用本次调用的参数，不按客户端传来的 numkeys 分配内存。
type commandKeyRange struct {
	args  []string
	step  int
	flags string
}

func (c commandCatalog) writeKeys(conn redcon.Conn, argv []string, withFlags bool) {
	name := strings.ToUpper(argv[0])
	cmd := c.byName[name]
	if cmd != nil && len(cmd.children) != 0 && len(argv) > 1 {
		cmd = c.byName[name+"|"+strings.ToUpper(argv[1])]
	}
	if cmd == nil || strings.Contains(name, "|") {
		conn.WriteError("ERR Invalid command specified")
		return
	}
	if len(cmd.keys) == 0 {
		conn.WriteError("ERR The command has no key arguments")
		return
	}
	if !cmd.accepts(len(argv)) {
		conn.WriteError("ERR Invalid number of arguments specified for command")
		return
	}
	ranges, ok := cmd.extractKeys(argv)
	if !ok {
		conn.WriteError("ERR Invalid arguments specified for command")
		return
	}
	n := 0
	for _, r := range ranges {
		n += len(r.args) / r.step
	}
	conn.WriteArray(n)
	for _, r := range ranges {
		var flags []string
		if withFlags {
			flags = strings.Fields(r.flags)
		}
		for i := 0; i < len(r.args); i += r.step {
			if withFlags {
				conn.WriteArray(2)
			}
			conn.WriteBulkString(r.args[i])
			if withFlags {
				writeCommandFlags(conn, flags)
			}
		}
	}
}

func (m *commandMeta) extractKeys(argv []string) ([]commandKeyRange, bool) {
	switch m.name {
	case "SORT", "SORT_RO":
		parsed, msg := parseSortArgs(argv[1:])
		if msg != "" || parsed.hasStore && m.name == "SORT_RO" {
			return nil, false
		}
		ranges := []commandKeyRange{{argv[1:2], 1, m.keys[0].flags}}
		if parsed.hasStore {
			ranges = append(ranges, commandKeyRange{[]string{parsed.storeDst}, 1, m.keys[2].flags})
		}
		return ranges, true
	case "GEORADIUS", "GEORADIUSBYMEMBER":
		ranges := []commandKeyRange{{argv[1:2], 1, m.keys[0].flags}}
		for i := m.keys[1].index; i < len(argv); i++ {
			if equalsIgnoreCase(argv[i], "STORE") || equalsIgnoreCase(argv[i], "STOREDIST") {
				if i+1 >= len(argv) {
					return nil, false
				}
				ranges = append(ranges[:1], commandKeyRange{argv[i+1 : i+2], 1, m.keys[1].flags})
				i++
			}
		}
		return ranges, true
	case "LMPOP", "ZMPOP", "BLMPOP", "BZMPOP":
		keys, _, _, msg := parseMPopArgs(argv[m.keys[0].index:], strings.Contains(m.name, "Z"))
		return []commandKeyRange{{keys, 1, m.keys[0].flags}}, msg == ""
	}
	ranges := make([]commandKeyRange, 0, len(m.keys))
	for _, k := range m.keys {
		start, end := k.index, k.index+k.last+1
		switch {
		case k.counted:
			if start >= len(argv) {
				return nil, false
			}
			n, err := strconv.Atoi(argv[start])
			if err != nil || n < 0 || n > len(argv)-start-1 || strconv.Itoa(n) != argv[start] {
				return nil, false
			}
			if n == 0 && !slices.Contains(m.flags, "no_mandatory_keys") {
				return nil, false
			}
			start++
			end = start + n
		case k.keyword == "STREAMS":
			if m.name == "XREADGROUP" && !equalsIgnoreCase(argv[1], "GROUP") {
				return nil, false
			}
			for start < len(argv) && !equalsIgnoreCase(argv[start], k.keyword) {
				switch {
				case equalsIgnoreCase(argv[start], "COUNT"), equalsIgnoreCase(argv[start], "BLOCK"):
					start += 2
				case m.name == "XREADGROUP" && equalsIgnoreCase(argv[start], "NOACK"):
					start++
				default:
					return nil, false
				}
			}
			start++
			if start >= len(argv) || (len(argv)-start)%k.limit != 0 {
				return nil, false
			}
			end = start + (len(argv)-start)/k.limit
		case k.last < 0:
			end = len(argv) + k.last + 1
		}
		if start > end || end > len(argv) || (end-start)%k.step != 0 {
			return nil, false
		}
		if m.name == "SET" {
			k.flags = keyOverwrite
			for _, arg := range argv[3:] {
				if equalsIgnoreCase(arg, "GET") {
					k.flags = keyModify
				}
			}
		}
		ranges = append(ranges, commandKeyRange{argv[start:end], k.step, k.flags})
	}
	return ranges, true
}

func (k commandKeySpec) write(conn redcon.Conn) {
	writeMapLen(conn, 3)
	conn.WriteBulkString("flags")
	writeCommandFlags(conn, strings.Fields(k.flags))
	conn.WriteBulkString("begin_search")
	writeMapLen(conn, 2)
	conn.WriteBulkString("type")
	switch {
	case k.unknown:
		conn.WriteBulkString("unknown")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 0)
	case k.keyword != "":
		conn.WriteBulkString("keyword")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 2)
		conn.WriteBulkString("keyword")
		conn.WriteBulkString(k.keyword)
		conn.WriteBulkString("startfrom")
		conn.WriteInt(k.index)
	default:
		conn.WriteBulkString("index")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 1)
		conn.WriteBulkString("index")
		conn.WriteInt(k.index)
	}
	conn.WriteBulkString("find_keys")
	writeMapLen(conn, 2)
	conn.WriteBulkString("type")
	switch {
	case k.unknown:
		conn.WriteBulkString("unknown")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 0)
	case k.counted:
		conn.WriteBulkString("keynum")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 3)
		conn.WriteBulkString("keynumidx")
		conn.WriteInt(0)
		conn.WriteBulkString("firstkey")
		conn.WriteInt(1)
		conn.WriteBulkString("keystep")
		conn.WriteInt(k.step)
	default:
		conn.WriteBulkString("range")
		conn.WriteBulkString("spec")
		writeMapLen(conn, 3)
		conn.WriteBulkString("lastkey")
		conn.WriteInt(k.last)
		conn.WriteBulkString("keystep")
		conn.WriteInt(k.step)
		conn.WriteBulkString("limit")
		conn.WriteInt(k.limit)
	}
}
