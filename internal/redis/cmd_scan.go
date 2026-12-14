package redis

import (
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

const (
	defaultScanCount = 10
	// COUNT 是提示值。即使传入最大整数，一次也只在读锁下检查有限个条目。
	maxScanCount = 1024
)

type scanOptions struct {
	cursor     uint64
	pattern    string
	count      int
	typ        valueType
	filterType bool
}

// 四个命令共用参数校验。只有键空间扫描允许 TYPE。
func parseScan(conn redcon.Conn, name string, args []string, keyspace bool) (scanOptions, bool) {
	opts := scanOptions{pattern: "*", count: defaultScanCount}
	if !keyspace && len(args) > 0 {
		args = args[1:]
	}
	if len(args) == 0 {
		conn.WriteError(errWrongArgs(name))
		return opts, false
	}
	cursor, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil {
		conn.WriteError("ERR invalid cursor")
		return opts, false
	}
	opts.cursor = cursor
	for i := 1; i < len(args); i += 2 {
		if i+1 == len(args) {
			conn.WriteError(errMsgSyntax)
			return opts, false
		}
		arg := args[i+1]
		switch {
		case equalsIgnoreCase(args[i], "MATCH"):
			opts.pattern = arg
		case equalsIgnoreCase(args[i], "COUNT"):
			n, err := strconv.ParseInt(arg, 10, 64)
			if err != nil || arg != strconv.FormatInt(n, 10) {
				conn.WriteError(errMsgNotInteger)
				return opts, false
			}
			if n < 1 {
				conn.WriteError(errMsgSyntax)
				return opts, false
			}
			if n > maxScanCount {
				n = maxScanCount
			}
			opts.count = int(n)
		case keyspace && equalsIgnoreCase(args[i], "TYPE"):
			opts.filterType = true
			opts.typ = parseValueType(strings.ToLower(arg))
		default:
			conn.WriteError(errMsgSyntax)
			return opts, false
		}
	}
	return opts, true
}

// 游标是未检查前缀的右开边界。新增只追加到末尾，删除只把末项移向前方，
// 所以未检查的存活项始终留在前缀内。已经检查的项可能再次出现，符合 Redis
// 的弱一致性约定。即使两页间删到长度小于游标，也要继续检查剩余前缀。
// 边界每次严格递减，过滤不命中也推进，不需要在连接上保留迭代器或快照。
func (opts scanOptions) window(size int) (start, end int) {
	end = size
	if opts.cursor != 0 && opts.cursor < uint64(size) {
		end = int(opts.cursor)
	}
	return max(0, end-opts.count), end
}

func scanReply(conn redcon.Conn, next int, items []string) {
	conn.WriteArray(2)
	conn.WriteBulkString(strconv.Itoa(next))
	conn.WriteArray(len(items))
	for _, item := range items {
		conn.WriteBulkString(item)
	}
}

func scanCollection(conn redcon.Conn, db *RedisDB, name string, typ valueType, args []string) {
	opts, ok := parseScan(conn, name, args, false)
	if !ok {
		return
	}
	key := args[0]
	db.tenant.mu.RLock()
	e := db.entries[key]
	if e == nil || db.keyExpiredNowUnsafe(key) {
		db.tenant.mu.RUnlock()
		scanReply(conn, 0, nil)
		return
	}
	if e.valueType() != typ {
		db.tenant.mu.RUnlock()
		conn.WriteError(ErrMsgWrongType)
		return
	}
	var names []string
	var hash map[string]string
	var zset *SortedSet
	width := 2
	switch typ {
	case TypeHash:
		idx := e.hashIndex()
		names, hash = idx.names, idx.dict
	case TypeSet:
		names, width = e.setIndex().names, 1
	case TypeZSet:
		zset = e.obj.(*SortedSet)
		names = zset.names
	}
	start, end := opts.window(len(names))
	items := make([]string, 0, (end-start)*width)
	for pos := end - 1; pos >= start; pos-- {
		member := names[pos]
		if !matchGlobPattern(opts.pattern, member) {
			continue
		}
		items = append(items, member)
		switch typ {
		case TypeHash:
			items = append(items, hash[member])
		case TypeZSet:
			items = append(items, formatScore(zset.dict[member]))
		}
	}
	db.tenant.mu.RUnlock()
	scanReply(conn, start, items)
}
