package redis

import (
	"strings"

	"github.com/tidwall/redcon"
)

// cmdSubscribe 处理 SUBSCRIBE 命令
func (s *Server) cmdSubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("SUBSCRIBE"))
		return
	}
	sub := getSubscriber(conn)
	if sub == nil {
		conn.WriteError("ERR subscribe is not available on this connection")
		return
	}
	for _, channel := range args {
		s.pubSub.Subscribe(sub, channel)
		writeSubConfirm(conn, "subscribe", channel, s.pubSub.SubCount(sub))
	}
	setSubscribed(conn, true)
}

// cmdPSubscribe 处理 PSUBSCRIBE 命令
func (s *Server) cmdPSubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("PSUBSCRIBE"))
		return
	}
	sub := getSubscriber(conn)
	if sub == nil {
		conn.WriteError("ERR psubscribe is not available on this connection")
		return
	}
	for _, pattern := range args {
		s.pubSub.PSubscribe(sub, pattern)
		writeSubConfirm(conn, "psubscribe", pattern, s.pubSub.SubCount(sub))
	}
	setSubscribed(conn, true)
}

// cmdUnsubscribe 处理 UNSUBSCRIBE 命令
func (s *Server) cmdUnsubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	sub := getSubscriber(conn)
	if sub == nil {
		// 从未订阅过的连接：按 Redis 语义回一条计数为 0 的空确认
		writeEmptyUnsubConfirm(conn, "unsubscribe")
		return
	}

	channels := args
	if len(channels) == 0 {
		channels = s.pubSub.SubChannels(sub)
		if len(channels) == 0 {
			writeEmptyUnsubConfirm(conn, "unsubscribe")
			setSubscribed(conn, s.pubSub.SubCount(sub) > 0)
			return
		}
	}
	for _, channel := range channels {
		s.pubSub.Unsubscribe(sub, channel)
		writeSubConfirm(conn, "unsubscribe", channel, s.pubSub.SubCount(sub))
	}
	setSubscribed(conn, s.pubSub.SubCount(sub) > 0)
}

// cmdPUnsubscribe 处理 PUNSUBSCRIBE 命令
func (s *Server) cmdPUnsubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	sub := getSubscriber(conn)
	if sub == nil {
		writeEmptyUnsubConfirm(conn, "punsubscribe")
		return
	}

	patterns := args
	if len(patterns) == 0 {
		patterns = s.pubSub.SubPatterns(sub)
		if len(patterns) == 0 {
			writeEmptyUnsubConfirm(conn, "punsubscribe")
			setSubscribed(conn, s.pubSub.SubCount(sub) > 0)
			return
		}
	}
	for _, pattern := range patterns {
		s.pubSub.PUnsubscribe(sub, pattern)
		writeSubConfirm(conn, "punsubscribe", pattern, s.pubSub.SubCount(sub))
	}
	setSubscribed(conn, s.pubSub.SubCount(sub) > 0)
}

// writeSubConfirm 输出 (P)SUBSCRIBE / (P)UNSUBSCRIBE 的三元组确认帧。
// RESP3 下这些确认帧同样是 push 类型，不是普通数组。
func writeSubConfirm(conn redcon.Conn, kind, name string, count int) {
	writePushLen(conn, 3)
	conn.WriteBulkString(kind)
	conn.WriteBulkString(name)
	conn.WriteInt(count)
}

// writeEmptyUnsubConfirm 输出无订阅可取消时的确认帧（channel 位为 nil）
func writeEmptyUnsubConfirm(conn redcon.Conn, kind string) {
	writePushLen(conn, 3)
	conn.WriteBulkString(kind)
	conn.WriteNull()
	conn.WriteInt(0)
}

// cmdPublish 处理 PUBLISH 命令
func (s *Server) cmdPublish(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 2 {
		conn.WriteError(errWrongArgs("PUBLISH"))
		return
	}
	conn.WriteInt(s.pubSub.Publish(getInstanceID(conn), args[0], args[1]))
}

// cmdPubsub 处理 PUBSUB 子命令
func (s *Server) cmdPubsub(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError(errWrongArgs("PUBSUB"))
		return
	}
	instanceID := getInstanceID(conn)
	subCmd := strings.ToUpper(args[0])
	switch subCmd {
	case "CHANNELS":
		pattern := ""
		if len(args) > 1 {
			pattern = args[1]
		}
		channels := s.pubSub.Channels(instanceID, pattern)
		conn.WriteArray(len(channels))
		for _, ch := range channels {
			conn.WriteBulkString(ch)
		}
	case "NUMSUB":
		channels := args[1:]
		result := s.pubSub.NumSub(instanceID, channels)
		conn.WriteArray(len(channels) * 2)
		for _, ch := range channels {
			conn.WriteBulkString(ch)
			conn.WriteInt(result[ch])
		}
	case "NUMPAT":
		conn.WriteInt(s.pubSub.NumPat(instanceID))
	case "HELP":
		writeSimpleHelp(conn, "PUBSUB", []string{
			"CHANNELS [<pattern>]",
			"    Return the currently active channels matching a <pattern> (default: '*').",
			"NUMPAT",
			"    Return number of subscriptions to patterns.",
			"NUMSUB [<channel> ...]",
			"    Return the number of subscribers for the specified channels, excluding",
			"    pattern subscriptions(default: no channels).",
		})
	default:
		conn.WriteError(errUnknownSubcommand(args[0], "PUBSUB"))
	}
}
