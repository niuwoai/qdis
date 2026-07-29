package redis

import (
	"crypto/sha1"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/tidwall/redcon"
)

// EVAL / EVALSHA / SCRIPT 的命令层。
//
// 加锁由 dispatch 的脚本分支统一完成（屏障写锁 + AOF 顺序锁），
// 这里的函数一律假定锁已持有，绝不能再取一次。

// parseEvalArgs 解析 EVAL/EVALSHA 共同的 `script numkeys key... arg...` 形态。
func parseEvalArgs(conn redcon.Conn, name string, args []string) (keys, argv []string, ok bool) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + name + "' command")
		return nil, nil, false
	}
	numKeys, err := strconv.Atoi(args[1])
	if err != nil {
		conn.WriteError("ERR value is not an integer or out of range")
		return nil, nil, false
	}
	if numKeys < 0 {
		conn.WriteError("ERR Number of keys can't be negative")
		return nil, nil, false
	}
	if numKeys > len(args)-2 {
		conn.WriteError("ERR Number of keys can't be greater than number of args")
		return nil, nil, false
	}
	return args[2 : 2+numKeys], args[2+numKeys:], true
}

// cmdEval 处理 EVAL / EVAL_RO。
func (s *Server) cmdEval(conn redcon.Conn, tenant *TenantStore, db *RedisDB, dbIndex int, args []string, readOnly bool) {
	name := "EVAL"
	if readOnly {
		name = "EVAL_RO"
	}
	keys, argv, ok := parseEvalArgs(conn, name, args)
	if !ok {
		return
	}
	body := args[0]
	// 与 Redis 一致：EVAL 执行过的脚本自动进缓存，之后可以直接 EVALSHA
	sha := tenant.scripts.put(body)
	s.execScript(conn, tenant, db, dbIndex, body, sha, keys, argv, readOnly)
}

// cmdEvalSha 处理 EVALSHA / EVALSHA_RO。
func (s *Server) cmdEvalSha(conn redcon.Conn, tenant *TenantStore, db *RedisDB, dbIndex int, args []string, readOnly bool) {
	name := "EVALSHA"
	if readOnly {
		name = "EVALSHA_RO"
	}
	keys, argv, ok := parseEvalArgs(conn, name, args)
	if !ok {
		return
	}
	body, found := tenant.scripts.get(args[0])
	if !found {
		// NOSCRIPT 前缀是约定：客户端库据此回落到 EVAL 重新加载脚本
		conn.WriteError("NOSCRIPT No matching script. Please use EVAL.")
		return
	}
	s.execScript(conn, tenant, db, dbIndex, body, strings.ToLower(args[0]), keys, argv, readOnly)
}

func (s *Server) execScript(conn redcon.Conn, tenant *TenantStore, db *RedisDB, dbIndex int,
	body, sha string, keys, argv []string, readOnly bool) {

	ctx := &luaCallCtx{
		server:   s,
		tenant:   tenant,
		db:       db,
		dbIndex:  dbIndex,
		readOnly: readOnly,
	}
	runWithRuntime(ctx, func(rt *luaRuntime) {
		rt.runScript(conn, body, sha, keys, argv)
	})
}

// cmdScript 处理 SCRIPT LOAD|EXISTS|FLUSH。
func (s *Server) cmdScript(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SCRIPT' command")
		return
	}
	switch {
	case equalsIgnoreCase(args[0], "LOAD"):
		if len(args) != 2 {
			conn.WriteError("ERR wrong number of arguments for 'script|load' command")
			return
		}
		conn.WriteBulkString(tenant.scripts.put(args[1]))

	case equalsIgnoreCase(args[0], "EXISTS"):
		if len(args) < 2 {
			conn.WriteError("ERR wrong number of arguments for 'script|exists' command")
			return
		}
		conn.WriteArray(len(args) - 1)
		for _, sha := range args[1:] {
			if _, ok := tenant.scripts.get(sha); ok {
				conn.WriteInt(1)
			} else {
				conn.WriteInt(0)
			}
		}

	case equalsIgnoreCase(args[0], "FLUSH"):
		// ASYNC/SYNC 都接受但一视同仁：我们的清空本来就是 O(1) 的
		if len(args) > 2 || (len(args) == 2 &&
			!equalsIgnoreCase(args[1], "ASYNC") && !equalsIgnoreCase(args[1], "SYNC")) {
			conn.WriteError(errMsgSyntax)
			return
		}
		tenant.scripts.flush()
		conn.WriteString("OK")

	case equalsIgnoreCase(args[0], "HELP"):
		help := []string{
			"SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
			"EXISTS <sha1> [<sha1> ...]",
			"    Return information about the existence of the scripts in the script cache.",
			"FLUSH [ASYNC|SYNC]",
			"    Flush the Lua scripts cache. Very dangerous on replicas.",
			"LOAD <script>",
			"    Load a script into the scripts cache without executing it.",
			"HELP",
			"    Print this help.",
		}
		conn.WriteArray(len(help))
		for _, line := range help {
			conn.WriteBulkString(line)
		}

	default:
		conn.WriteError("ERR unknown subcommand '" + args[0] + "'. Try SCRIPT HELP.")
	}
}

// scriptSHA 计算脚本的 SHA1，供测试与内部使用。
func scriptSHA(body string) string {
	sum := sha1.Sum([]byte(body))
	return hex.EncodeToString(sum[:])
}
