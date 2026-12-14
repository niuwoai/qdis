package redis

import (
	"slices"
	"strings"

	"github.com/tidwall/redcon"
)

// 顶层命令、参数范围和写属性来自路由使用的同一张表。初始化后目录只读。
type commandCatalog struct {
	byName map[string]*commandMeta
	top    []*commandMeta
	all    []*commandMeta
}

type commandMeta struct {
	name       string
	arity      int
	flags      []string
	categories []string
	keys       []commandKeySpec
	children   []*commandMeta
	doc        commandDoc
}

var discovery = buildCommandCatalog()

func buildCommandCatalog() commandCatalog {
	catalog := commandCatalog{byName: make(map[string]*commandMeta, len(commandTable))}
	names := make([]string, 0, len(commandTable))
	for name := range commandTable {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		spec := commandTable[name]
		arity := spec.minArgs + 1
		if spec.maxArgs != spec.minArgs {
			arity = -arity
		}
		cmd := newCommandMeta(name, arity, spec.write)
		catalog.top = append(catalog.top, cmd)
		catalog.all = append(catalog.all, cmd)
		catalog.byName[name] = cmd
		for _, sub := range commandChildren[name] {
			child := newCommandMeta(name+"|"+sub.name, sub.arity, spec.write && sub.name != "HELP")
			cmd.children = append(cmd.children, child)
			catalog.all = append(catalog.all, child)
			catalog.byName[child.name] = child
		}
	}
	return catalog
}

// arity 包含父命令和子命令两个词。CONFIG SET 仅返回不支持，不对客户端宣告。
var commandChildren = map[string][]struct {
	name  string
	arity int
}{
	"COMMAND": {{"COUNT", 2}, {"DOCS", -2}, {"GETKEYS", -3}, {"GETKEYSANDFLAGS", -3}, {"HELP", 2}, {"INFO", -2}, {"LIST", -2}},
	"CLIENT":  {{"GETNAME", 2}, {"HELP", 2}, {"ID", 2}, {"INFO", 2}, {"SETINFO", 4}, {"SETNAME", 3}},
	"CONFIG":  {{"GET", -3}, {"HELP", 2}, {"RESETSTAT", 2}},
	"OBJECT":  {{"ENCODING", 3}, {"FREQ", 3}, {"HELP", 2}, {"IDLETIME", 3}, {"REFCOUNT", 3}},
	"PUBSUB":  {{"CHANNELS", -2}, {"HELP", 2}, {"NUMPAT", 2}, {"NUMSUB", -2}},
	"SCRIPT":  {{"EXISTS", -3}, {"FLUSH", -2}, {"HELP", 2}, {"LOAD", 3}},
	"XGROUP":  {{"CREATE", -5}, {"CREATECONSUMER", 5}, {"DELCONSUMER", 5}, {"DESTROY", 4}, {"HELP", 2}, {"SETID", -5}},
	"XINFO":   {{"CONSUMERS", 4}, {"GROUPS", 3}, {"HELP", 2}, {"STREAM", -3}},
}

func (m *commandMeta) accepts(argc int) bool {
	return m.arity == argc || (m.arity < 0 && argc >= -m.arity)
}

// INFO 保留顺序、重复项和未知命令的空位。DOCS 为 map，只输出唯一的已知名称。
func (c commandCatalog) selectCommands(names []string, docs bool) []*commandMeta {
	if len(names) == 0 {
		return c.top
	}
	var selected []*commandMeta
	seen := make(map[*commandMeta]bool)
	for _, name := range names {
		cmd := c.byName[strings.ToUpper(name)]
		if docs {
			if cmd == nil || seen[cmd] {
				continue
			}
			seen[cmd] = true
		}
		selected = append(selected, cmd)
	}
	return selected
}

func (c commandCatalog) writeList(conn redcon.Conn, args []string) {
	var filter, value string
	if len(args) != 0 {
		if len(args) != 3 || !equalsIgnoreCase(args[0], "FILTERBY") {
			conn.WriteError(errMsgSyntax)
			return
		}
		filter, value = strings.ToUpper(args[1]), lowerASCII(args[2])
		switch filter {
		case "ACLCAT":
			value = "@" + strings.TrimPrefix(value, "@")
		case "PATTERN":
		case "MODULE":
			// 目前只注册内建命令。
			conn.WriteArray(0)
			return
		default:
			conn.WriteError(errMsgSyntax)
			return
		}
	}
	names := make([]string, 0, len(c.all))
	for _, cmd := range c.all {
		name := lowerASCII(cmd.name)
		if filter == "PATTERN" && !matchGlobPattern(value, name) {
			continue
		}
		if filter == "ACLCAT" && !slices.Contains(cmd.categories, value) {
			continue
		}
		names = append(names, name)
	}
	conn.WriteArray(len(names))
	for _, name := range names {
		conn.WriteBulkString(name)
	}
}

func newCommandMeta(name string, arity int, write bool) *commandMeta {
	m := &commandMeta{name: name, arity: arity, doc: commandDocs[name]}
	m.keys = discoveryKeySpecs(name, write)
	// 连接、管理、事务与 Pub/Sub 命令不能只因没有写数据就宣告为只读。
	switch {
	case m.doc.group == "pubsub":
		m.flags = append(m.flags, "pubsub")
	case write:
		m.flags = append(m.flags, "write")
		m.categories = append(m.categories, "@write")
	case name != "WATCH" && (len(m.keys) != 0 || name == "KEYS" || name == "SCAN" || name == "RANDOMKEY" || name == "DBSIZE"):
		m.flags = append(m.flags, "readonly")
		m.categories = append(m.categories, "@read")
	}
	switch m.doc.group {
	case "generic":
		m.categories = append(m.categories, "@keyspace")
	case "sorted-set":
		m.categories = append(m.categories, "@sortedset")
	case "transactions":
		m.categories = append(m.categories, "@transaction")
	case "server":
		if name == "DBSIZE" || name == "FLUSHDB" || name == "FLUSHALL" {
			m.categories = append(m.categories, "@keyspace")
		} else if name == "COMMAND" || strings.HasPrefix(name, "COMMAND|") {
			m.categories = append(m.categories, "@connection")
		}
	default:
		m.categories = append(m.categories, "@"+m.doc.group)
	}
	switch name {
	case "SET", "SETEX", "PSETEX", "SETNX", "MSET", "MSETNX", "APPEND", "SETRANGE", "GETSET",
		"INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "HSET", "HMSET", "HSETNX", "HINCRBY", "HINCRBYFLOAT",
		"ZADD", "ZINCRBY", "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LINSERT", "LSET", "SADD", "SMOVE",
		"SETBIT", "BITFIELD", "BITOP", "GEOADD", "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER",
		"ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "ZRANGESTORE", "SDIFFSTORE", "SINTERSTORE", "SUNIONSTORE",
		"COPY", "RESTORE", "SORT", "PFADD", "PFMERGE", "XADD", "XGROUP|CREATE", "XGROUP|CREATECONSUMER":
		m.flags = append(m.flags, "denyoom")
	}
	if isBlockingCommand(name) || name == "XREAD" || name == "XREADGROUP" {
		m.flags = append(m.flags, "blocking")
		m.categories = append(m.categories, "@blocking")
	}
	switch name {
	case "GET", "STRLEN", "GETDEL", "GETEX", "GETBIT", "SETBIT", "APPEND", "INCR", "DECR", "INCRBY", "DECRBY",
		"INCRBYFLOAT", "MGET", "EXISTS", "EXPIRE", "EXPIREAT", "PEXPIRE", "PEXPIREAT", "EXPIRETIME", "PEXPIRETIME",
		"PERSIST", "TTL", "PTTL", "TYPE", "TOUCH", "HGET", "HMGET", "HSET", "HSETNX", "HMSET", "HLEN", "HEXISTS",
		"HSTRLEN", "HDEL", "HINCRBY", "HINCRBYFLOAT", "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LPOP", "RPOP", "LLEN",
		"SADD", "SREM", "SCARD", "SISMEMBER", "SMISMEMBER", "SMOVE", "ZADD", "ZCARD", "ZCOUNT", "ZLEXCOUNT", "ZINCRBY",
		"ZRANK", "ZREVRANK", "ZREM", "ZSCORE", "ZMSCORE", "ZPOPMIN", "ZPOPMAX", "XADD", "XLEN", "XACK", "XDEL",
		"PING", "ECHO", "AUTH", "HELLO", "SELECT", "QUIT", "MULTI", "UNWATCH", "WATCH", "DISCARD", "DBSIZE", "TIME":
		m.flags = append(m.flags, "fast")
		m.categories = append(m.categories, "@fast")
	default:
		m.categories = append(m.categories, "@slow")
	}
	switch name {
	case "KEYS", "FLUSHDB", "FLUSHALL", "RESTORE", "SORT", "SORT_RO", "CONFIG|GET", "CONFIG|RESETSTAT", "INFO", "ROLE":
		m.categories = append(m.categories, "@dangerous")
	}
	switch name {
	case "CONFIG|GET", "CONFIG|RESETSTAT", "ROLE":
		m.flags = append(m.flags, "admin")
		m.categories = append(m.categories, "@admin")
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO":
		m.flags = append(m.flags, "noscript", "no_mandatory_keys")
	}
	for _, spec := range m.keys {
		if spec.keyword != "" || spec.counted || spec.unknown {
			m.flags = append(m.flags, "movablekeys")
			break
		}
	}
	return m
}

func writeCommandFlags(conn redcon.Conn, flags []string) {
	writeSetLen(conn, len(flags))
	for _, flag := range flags {
		conn.WriteString(flag)
	}
}

func writeCommandInfos(conn redcon.Conn, commands []*commandMeta) {
	conn.WriteArray(len(commands))
	for _, m := range commands {
		if m == nil {
			conn.WriteNull()
			continue
		}
		conn.WriteArray(10)
		conn.WriteBulkString(lowerASCII(m.name))
		conn.WriteInt(m.arity)
		writeCommandFlags(conn, m.flags)
		first, last, step := m.legacyKeyPositions()
		conn.WriteInt(first)
		conn.WriteInt(last)
		conn.WriteInt(step)
		writeCommandFlags(conn, m.categories)
		conn.WriteArray(0) // 当前没有额外的路由提示。
		conn.WriteArray(len(m.keys))
		for _, spec := range m.keys {
			spec.write(conn)
		}
		writeCommandInfos(conn, m.children)
	}
}
