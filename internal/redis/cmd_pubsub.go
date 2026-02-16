package redis

import (
	"strings"

	"github.com/tidwall/redcon"
)

// cmdSubscribe 处理 SUBSCRIBE 命令
func (s *Server) cmdSubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'SUBSCRIBE' command")
		return
	}
	instanceID := getInstanceID(conn)
	for i, channel := range args {
		s.pubSub.Subscribe(instanceID, conn, channel)
		conn.WriteArray(3)
		conn.WriteBulkString("subscribe")
		conn.WriteBulkString(channel)
		conn.WriteInt(i + 1) // 当前订阅的 channel 数
	}
	setSubscribed(conn, true)
}

// cmdUnsubscribe 处理 UNSUBSCRIBE 命令
func (s *Server) cmdUnsubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	instanceID := getInstanceID(conn)
	if len(args) == 0 {
		// UNSUBSCRIBE 无参数：取消所有 channel
		channels := s.pubSub.GetConnChannels(instanceID, conn)
		for i, ch := range channels {
			s.pubSub.Unsubscribe(instanceID, conn, ch)
			remaining := len(channels) - i - 1 + len(s.pubSub.GetConnPatterns(instanceID, conn))
			conn.WriteArray(3)
			conn.WriteBulkString("unsubscribe")
			conn.WriteBulkString(ch)
			conn.WriteInt(remaining)
		}
		// 同时取消所有 pattern
		patterns := s.pubSub.GetConnPatterns(instanceID, conn)
		for i, pat := range patterns {
			s.pubSub.PUnsubscribe(instanceID, conn, pat)
			remaining := len(patterns) - i - 1
			conn.WriteArray(3)
			conn.WriteBulkString("punsubscribe")
			conn.WriteBulkString(pat)
			conn.WriteInt(remaining)
		}
		setSubscribed(conn, false)
		return
	}
	for _, channel := range args {
		s.pubSub.Unsubscribe(instanceID, conn, channel)
		remaining := len(s.pubSub.GetConnChannels(instanceID, conn)) + len(s.pubSub.GetConnPatterns(instanceID, conn))
		conn.WriteArray(3)
		conn.WriteBulkString("unsubscribe")
		conn.WriteBulkString(channel)
		conn.WriteInt(remaining)
	}
	if len(s.pubSub.GetConnChannels(instanceID, conn)) == 0 &&
		len(s.pubSub.GetConnPatterns(instanceID, conn)) == 0 {
		setSubscribed(conn, false)
	}
}

// cmdPSubscribe 处理 PSUBSCRIBE 命令
func (s *Server) cmdPSubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'PSUBSCRIBE' command")
		return
	}
	instanceID := getInstanceID(conn)
	for i, pattern := range args {
		s.pubSub.PSubscribe(instanceID, conn, pattern)
		conn.WriteArray(3)
		conn.WriteBulkString("psubscribe")
		conn.WriteBulkString(pattern)
		conn.WriteInt(i + 1) // 当前订阅的 pattern 数
	}
	setSubscribed(conn, true)
}

// cmdPUnsubscribe 处理 PUNSUBSCRIBE 命令
func (s *Server) cmdPUnsubscribe(conn redcon.Conn, tenant *TenantStore, args []string) {
	instanceID := getInstanceID(conn)
	if len(args) == 0 {
		patterns := s.pubSub.GetConnPatterns(instanceID, conn)
		for i, pat := range patterns {
			s.pubSub.PUnsubscribe(instanceID, conn, pat)
			remaining := len(patterns) - i - 1 + len(s.pubSub.GetConnChannels(instanceID, conn))
			conn.WriteArray(3)
			conn.WriteBulkString("punsubscribe")
			conn.WriteBulkString(pat)
			conn.WriteInt(remaining)
		}
		if len(s.pubSub.GetConnChannels(instanceID, conn)) == 0 {
			setSubscribed(conn, false)
		}
		return
	}
	for _, pattern := range args {
		s.pubSub.PUnsubscribe(instanceID, conn, pattern)
		remaining := len(s.pubSub.GetConnChannels(instanceID, conn)) + len(s.pubSub.GetConnPatterns(instanceID, conn))
		conn.WriteArray(3)
		conn.WriteBulkString("punsubscribe")
		conn.WriteBulkString(pattern)
		conn.WriteInt(remaining)
	}
	if len(s.pubSub.GetConnChannels(instanceID, conn)) == 0 &&
		len(s.pubSub.GetConnPatterns(instanceID, conn)) == 0 {
		setSubscribed(conn, false)
	}
}

// cmdPublish 处理 PUBLISH 命令
func (s *Server) cmdPublish(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'PUBLISH' command")
		return
	}
	channel := args[0]
	message := args[1]
	instanceID := getInstanceID(conn)
	count := s.pubSub.Publish(instanceID, channel, message)
	conn.WriteInt(count)
}

// cmdPubsub 处理 PUBSUB 子命令
func (s *Server) cmdPubsub(conn redcon.Conn, tenant *TenantStore, args []string) {
	if len(args) < 1 {
		conn.WriteError("ERR wrong number of arguments for 'PUBSUB' command")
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
	default:
		conn.WriteError("ERR unknown subcommand '" + subCmd + "'")
	}
}
