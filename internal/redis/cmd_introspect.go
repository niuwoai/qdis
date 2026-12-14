package redis

import (
	"strconv"
	"strings"

	"github.com/tidwall/redcon"

	"qlite-redis/config"
)

// 本文件实现客户端与运维工具在握手、探测阶段会用到的内省类命令。
//
// 它们不碰 keyspace，但缺失会造成两类后果：
//
//   - ECHO 缺失会**直接弄坏 redis-cli --pipe**。--pipe 在数据末尾发一条 ECHO
//     作为完成哨兵，收到错误后会等到 30 秒超时退出，批量导入这条最常用的
//     运维路径因此不可用。这是本文件存在的首要原因。
//   - CONFIG / CLIENT / COMMAND / HELLO 缺失不会阻断连接（主流客户端库都容错），
//     但会在日志里刷错误、让 redis-benchmark 报 "Could not fetch server CONFIG"，
//     也让 go-redis 的 CLIENT SETINFO 每次连接都失败一次。

// cmdEcho 处理 ECHO 命令
func (s *Server) cmdEcho(conn redcon.Conn, args []string) {
	if len(args) != 1 {
		conn.WriteError(errWrongArgs("ECHO"))
		return
	}
	conn.WriteBulkString(args[0])
}

// cmdHello 处理 HELLO 命令，支持 RESP2 与 RESP3 协商。
//
// 其他版本号返回 NOPROTO，客户端据此回落——直接回 "unknown command"
// 会让部分客户端把它当成致命错误。
func (s *Server) cmdHello(conn redcon.Conn, args []string) {
	cctx := getConnCtx(conn)

	// HELLO [protover [AUTH username password] [SETNAME clientname]]
	// protover 缺省时仅返回服务器信息，不切换协议。
	proto := cctx.proto
	idx := 0
	if len(args) > 0 {
		if ver, err := strconv.Atoi(args[0]); err == nil {
			if ver != 2 && ver != 3 {
				conn.WriteError("NOPROTO unsupported protocol version")
				return
			}
			proto = ver
			idx = 1
		} else if up := strings.ToUpper(args[0]); up != "AUTH" && up != "SETNAME" {
			conn.WriteError("NOPROTO unsupported protocol version")
			return
		}
	}

	// 解析 AUTH / SETNAME 子参数。AUTH 与 AUTH 命令共用同一套校验，
	// 必须在写出 HELLO 成功回复之前完成认证，否则 go-redis 等客户端会因
	// HELLO 返回成功而跳过单独 AUTH，导致连接实际未认证、后续命令 NOAUTH。
	var authUsername, authPassword, setName string
	hasAuth, hasSetName := false, false
	for i := idx; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "AUTH":
			if hasAuth || i+2 >= len(args) {
				conn.WriteError(errWrongArgs("HELLO"))
				return
			}
			hasAuth = true
			authUsername, authPassword = args[i+1], args[i+2]
			i += 2
		case "SETNAME":
			if hasSetName || i+1 >= len(args) {
				conn.WriteError(errWrongArgs("HELLO"))
				return
			}
			hasSetName = true
			setName = args[i+1]
			i += 1
		default:
			conn.WriteError("ERR Syntax error in HELLO arguments")
			return
		}
	}
	if hasAuth && !s.authenticateCredentials(conn, authUsername, authPassword) {
		return
	}

	// 认证通过（或无需认证）后再提交协议版本，避免失败时残留半协商状态。
	// 注意本条 HELLO 的回复也要按新版本发出——客户端从这一刻起按新协议解析。
	cctx.proto = proto
	if proto == 3 {
		cctx.resp3.Conn = conn
		conn = &cctx.resp3
	}
	if setName != "" {
		cctx.name = setName
	}

	// RESP3 下 HELLO 回的是 map，RESP2 下是扁平的 key-value 数组
	writeMapLen(conn, 7)
	conn.WriteBulkString("server")
	conn.WriteBulkString("qlite-redis")
	conn.WriteBulkString("version")
	conn.WriteBulkString(config.Version)
	conn.WriteBulkString("proto")
	if cctx.proto == 3 {
		conn.WriteInt(3)
	} else {
		conn.WriteInt(2)
	}
	conn.WriteBulkString("id")
	conn.WriteInt(connectionID(conn))
	conn.WriteBulkString("mode")
	conn.WriteBulkString("standalone")
	conn.WriteBulkString("role")
	if ReplicaMode.Load() {
		conn.WriteBulkString("replica")
	} else {
		conn.WriteBulkString("master")
	}
	conn.WriteBulkString("modules")
	conn.WriteArray(0)
}

// cmdRole 处理 ROLE 命令。
func (s *Server) cmdRole(conn redcon.Conn, args []string) {
	if len(args) != 0 {
		conn.WriteError(errWrongArgs("ROLE"))
		return
	}
	isReplica := ReplicaMode.Load()
	status := RoleStatus{State: "connect"}
	if fn := roleStatus.Load(); fn != nil {
		status = (*fn)(isReplica)
	}
	if isReplica {
		conn.WriteArray(5)
		conn.WriteBulkString("slave")
		conn.WriteBulkString(status.Host)
		conn.WriteInt(status.Port)
		conn.WriteBulkString(status.State)
		conn.WriteInt64(status.Offset)
		return
	}
	conn.WriteArray(3)
	conn.WriteBulkString("master")
	conn.WriteInt64(status.Offset)
	conn.WriteArray(0)
}

// cmdClient 处理 CLIENT 命令的子集。
func (s *Server) cmdClient(conn redcon.Conn, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("CLIENT"))
		return
	}
	c := getConnCtx(conn)

	switch strings.ToUpper(args[0]) {
	case "ID":
		conn.WriteInt(connectionID(conn))

	case "GETNAME":
		if c.name == "" {
			conn.WriteNull()
			return
		}
		conn.WriteBulkString(c.name)

	case "SETNAME":
		if len(args) != 2 {
			conn.WriteError(errWrongArgs("CLIENT|SETNAME"))
			return
		}
		// Redis 不允许名字里带空格或换行，否则会破坏 CLIENT LIST 的格式
		if strings.ContainsAny(args[1], " \n\r") {
			conn.WriteError("ERR Client names cannot contain spaces, newlines or special characters.")
			return
		}
		c.name = args[1]
		conn.WriteString("OK")

	case "SETINFO":
		// go-redis 等客户端在建连时上报库名与版本，仅作记录，回 OK 即可
		if len(args) != 3 {
			conn.WriteError(errWrongArgs("CLIENT|SETINFO"))
			return
		}
		switch strings.ToUpper(args[1]) {
		case "LIB-NAME":
			c.libName = args[2]
		case "LIB-VER":
			c.libVer = args[2]
		default:
			conn.WriteError("ERR Unrecognized option '" + args[1] + "'")
			return
		}
		conn.WriteString("OK")

	case "INFO":
		// RESP3 下是 verbatim string（=，带 txt: 前缀）
		writeVerbatim(conn, clientInfoLine(conn, c))

	case "HELP":
		writeSimpleHelp(conn, "CLIENT", []string{
			"ID",
			"    Return the ID of the current connection.",
			"GETNAME",
			"    Return the name of the current connection.",
			"SETNAME <name>",
			"    Assign the name <name> to the current connection.",
			"SETINFO <option> <value>",
			"    Set client meta attr. Options are: lib-name, lib-ver.",
			"INFO",
			"    Return information about the current client connection.",
		})
	default:
		conn.WriteError(errUnknownSubcommand(args[0], "CLIENT"))
	}
}

// clientProtoVersion 返回连接协商到的协议版本；未协商过按 2 计。
func clientProtoVersion(c *connCtx) int {
	if c.proto == 3 {
		return 3
	}
	return 2
}

// clientInfoLine 按 Redis 的 CLIENT INFO 格式输出当前连接的信息。
func clientInfoLine(conn redcon.Conn, c *connCtx) string {
	var b strings.Builder
	b.WriteString("id=" + strconv.Itoa(connectionID(conn)))
	b.WriteString(" addr=" + c.remoteAddr)
	b.WriteString(" name=" + c.name)
	b.WriteString(" db=" + strconv.Itoa(c.selectedDB))
	b.WriteString(" resp=" + strconv.Itoa(clientProtoVersion(c)))
	b.WriteString(" lib-name=" + c.libName)
	b.WriteString(" lib-ver=" + c.libVer)
	return b.String()
}

// cmdConfig 处理 CONFIG 命令的只读子集。
//
// 只实现 GET：本服务的配额是**按租户**下发的（通过 REST 控制 API），
// 没有全局可写的配置项。CONFIG SET 若假装成功会造成更坏的后果——
// 客户端以为改了参数，实际什么都没发生。因此明确报错。
func (s *Server) cmdConfig(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("CONFIG"))
		return
	}

	switch strings.ToUpper(args[0]) {
	case "GET":
		if len(args) < 2 {
			conn.WriteError(errWrongArgs("CONFIG|GET"))
			return
		}
		params := s.configParams(tenant)
		// 按 glob 匹配，与 Redis 一致（redis-benchmark 用的是 CONFIG GET save 之类）
		matched := make([]string, 0, len(params)*2)
		for _, name := range configParamOrder {
			for _, pattern := range args[1:] {
				if matchGlobPattern(strings.ToLower(pattern), name) {
					matched = append(matched, name, params[name])
					break
				}
			}
		}
		// matched 是 name/value 交替；RESP3 下要作为 map 发出
		writeMapLen(conn, len(matched)/2)
		for _, v := range matched {
			conn.WriteBulkString(v)
		}

	case "SET":
		conn.WriteError("ERR CONFIG SET is not supported: 配额与策略按租户下发，请使用控制 API")

	case "RESETSTAT":
		conn.WriteString("OK")

	case "HELP":
		writeSimpleHelp(conn, "CONFIG", []string{
			"GET <pattern>",
			"    Return parameters matching the glob-like <pattern> and their values.",
			"RESETSTAT",
			"    Reset statistics reported by the INFO command.",
		})
	default:
		conn.WriteError(errUnknownSubcommand(args[0], "CONFIG"))
	}
}

// configParamOrder 固定输出顺序，让响应可预期、便于测试。
var configParamOrder = []string{"maxmemory", "maxmemory-policy", "appendonly", "save", "databases"}

// configParams 返回映射到真实状态的配置项。
// 这里的值都是**当前租户**的实际配置，不是编造的占位值。
func (s *Server) configParams(tenant *TenantStore) map[string]string {
	appendonly := "no"
	if s.aof.Load() != nil {
		appendonly = "yes"
	}
	return map[string]string{
		"maxmemory":        strconv.FormatInt(tenant.GetMemoryLimit(), 10),
		"maxmemory-policy": tenant.EvictionPolicy().String(),
		"appendonly":       appendonly,
		// 本服务的快照周期由启动参数控制，不按 Redis 的 save 规则表达
		"save":      "",
		"databases": strconv.Itoa(NumDBs),
	}
}

// cmdCommand 只查询启动时从 commandTable 构建的只读目录，不执行待查询的命令。
func (s *Server) cmdCommand(conn redcon.Conn, args []string) {
	if len(args) == 0 {
		writeCommandInfos(conn, discovery.top)
		return
	}
	sub := discovery.byName["COMMAND|"+strings.ToUpper(args[0])]
	if sub == nil {
		conn.WriteError(errUnknownSubcommand(args[0], "COMMAND"))
		return
	}
	if !sub.accepts(len(args) + 1) {
		conn.WriteError(errWrongArgs(sub.name))
		return
	}
	switch sub.name {
	case "COMMAND|COUNT":
		conn.WriteInt(len(discovery.top))
	case "COMMAND|INFO":
		writeCommandInfos(conn, discovery.selectCommands(args[1:], false))
	case "COMMAND|DOCS":
		writeCommandDocs(conn, discovery.selectCommands(args[1:], true))
	case "COMMAND|LIST":
		discovery.writeList(conn, args[1:])
	case "COMMAND|GETKEYS", "COMMAND|GETKEYSANDFLAGS":
		discovery.writeKeys(conn, args[1:], sub.name == "COMMAND|GETKEYSANDFLAGS")
	case "COMMAND|HELP":
		writeSimpleHelp(conn, "COMMAND", []string{
			"COUNT",
			"    Return the number of top-level commands.",
			"DOCS [<command-name> ...]",
			"    Return documentation for the given commands or all commands.",
			"GETKEYS <command> [<arg> ...]",
			"    Extract keys from the given command.",
			"GETKEYSANDFLAGS <command> [<arg> ...]",
			"    Extract keys and their access flags.",
			"INFO [<command-name> ...]",
			"    Return metadata for the given commands or all commands.",
			"LIST [FILTERBY <MODULE <name> | ACLCAT <category> | PATTERN <pattern>>]",
			"    Return the names of matching commands and subcommands.",
		})
	}
}
