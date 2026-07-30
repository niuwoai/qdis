package redis

import (
	"strconv"

	"github.com/tidwall/redcon"
)

// RESP3 支持。
//
// 协议版本按连接记录（HELLO 3 协商），差异只体现在**写出的类型**上，命令的
// 逻辑一律不变。差异面是拿真实 Redis 逐条对拍出来的（同一批命令分别用 RESP2
// 与 RESP3 连接跑，对比原始字节），共 22 处：
//
//	map(%)      HGETALL / CONFIG GET / XINFO STREAM
//	set(~)      SMEMBERS / SUNION / SINTER / SDIFF / SPOP key count
//	double(,)   ZSCORE / ZMSCORE / ZINCRBY / ZADD INCR / ZPOPMIN|MAX 的分值 /
//	            带 WITHSCORES 的范围查询的分值 / GEOPOS 的坐标
//	嵌套对      ZRANGE WITHSCORES / ZRANDMEMBER WITHSCORES / HRANDFIELD WITHVALUES
//	null(_)     所有原本写 $-1 / *-1 的地方
//	verbatim(=) CLIENT INFO
//
// 不在其中的容易想当然：SISMEMBER 与 EXPIRE 仍是整数而不是布尔，
// INCRBYFLOAT 与 GEODIST 仍是 bulk string 而不是 double，
// SRANDMEMBER 仍是数组而不是 set。这些都实测确认过。
//
// 实现方式是包一层连接而不是给每个命令加分支：WriteNull 的调用点遍布各处，
// 靠包装统一改掉；只有类型确实不同的那十几处才显式调用下面的辅助函数。

// resp3Conn 覆写与 RESP2 形态不同的写法。
//
// 目前只需要覆写 WriteNull——它的调用点太多，逐个改既繁琐又容易漏。
// 其余差异都集中在少数命令里，由下面的辅助函数按需处理。
type resp3Conn struct {
	redcon.Conn
}

func (c *resp3Conn) WriteNull() { c.WriteRaw([]byte("_\r\n")) }

// resp3Marker 让「是否 RESP3」这个信息能穿过外层包装。
//
// 不能直接断言 *resp3Conn：写命令走的是 trackingConn，它把 resp3Conn 包在里面，
// 断言会失败。这个坑很隐蔽——WriteNull 靠接口嵌入自动转发，看着像是生效了，
// 而 map/set/double 这些要显式判断的地方却全部退回了 RESP2。
type resp3Marker interface {
	resp3Enabled() bool
}

func (c *resp3Conn) resp3Enabled() bool { return true }

// isRESP3 报告这条连接是否已协商到 RESP3。
//
// 脚本执行、AOF 重放、复制应用用的都是内存里的假连接，它们不实现这个接口，
// 因此稳定地按 RESP2 走——否则落进 AOF 的会是 RESP3 的字节。
func isRESP3(conn redcon.Conn) bool {
	m, ok := conn.(resp3Marker)
	return ok && m.resp3Enabled()
}

// writeMapLen 写出 map 头。pairs 是键值对数，不是元素总数。
func writeMapLen(conn redcon.Conn, pairs int) {
	if isRESP3(conn) {
		conn.WriteRaw([]byte("%" + strconv.Itoa(pairs) + "\r\n"))
		return
	}
	conn.WriteArray(pairs * 2)
}

// writeSetLen 写出 set 头。
func writeSetLen(conn redcon.Conn, n int) {
	if isRESP3(conn) {
		conn.WriteRaw([]byte("~" + strconv.Itoa(n) + "\r\n"))
		return
	}
	conn.WriteArray(n)
}

// writeDouble 写出一个分值：RESP3 用 double 类型，RESP2 仍是 bulk string。
// 两种协议下数值的文本形式相同，都走 formatScore。
func writeDouble(conn redcon.Conn, v float64) {
	if isRESP3(conn) {
		conn.WriteRaw([]byte("," + formatScore(v) + "\r\n"))
		return
	}
	conn.WriteBulkString(formatScore(v))
}

// writeDoubleString 用于已经是字符串形式的数值（GEOPOS 的坐标）。
func writeDoubleString(conn redcon.Conn, s string) {
	if isRESP3(conn) {
		conn.WriteRaw([]byte("," + s + "\r\n"))
		return
	}
	conn.WriteBulkString(s)
}

// writePushLen 写出推送帧头：RESP3 用 `>`，RESP2 退化成普通数组。
// Pub/Sub 的消息与订阅确认都走这条。
func writePushLen(conn redcon.Conn, n int) {
	if isRESP3(conn) {
		conn.WriteRaw([]byte(">" + strconv.Itoa(n) + "\r\n"))
		return
	}
	conn.WriteArray(n)
}

// writeVerbatim 写出 verbatim string（RESP3 的 `=`，带 3 字节格式前缀）。
func writeVerbatim(conn redcon.Conn, s string) {
	if isRESP3(conn) {
		body := "txt:" + s
		conn.WriteRaw([]byte("=" + strconv.Itoa(len(body)) + "\r\n" + body + "\r\n"))
		return
	}
	conn.WriteBulkString(s)
}

// writeScoredMembers 输出「成员 + 分值」序列。
//
// RESP2 是扁平数组 [m1, s1, m2, s2]，RESP3 是二元组数组 [[m1, s1], [m2, s2]]。
// 这是 RESP3 里最容易被忽略的一处：类型没变（都是数组），但**嵌套层数变了**，
// 按扁平结构解析的客户端会直接错位。
func writeScoredMembers(conn redcon.Conn, members []ZMember) {
	if isRESP3(conn) {
		conn.WriteArray(len(members))
		for _, m := range members {
			conn.WriteArray(2)
			conn.WriteBulkString(m.Member)
			writeDouble(conn, m.Score)
		}
		return
	}
	conn.WriteArray(len(members) * 2)
	for _, m := range members {
		conn.WriteBulkString(m.Member)
		conn.WriteBulkString(formatScore(m.Score))
	}
}

// writeFieldValuePairs 输出「字段 + 值」序列，用于 HRANDFIELD WITHVALUES。
// 与 writeScoredMembers 同理：RESP3 下变成二元组数组。
func writeFieldValuePairs(conn redcon.Conn, pairs []string) {
	if isRESP3(conn) {
		conn.WriteArray(len(pairs) / 2)
		for i := 0; i+1 < len(pairs); i += 2 {
			conn.WriteArray(2)
			conn.WriteBulkString(pairs[i])
			conn.WriteBulkString(pairs[i+1])
		}
		return
	}
	conn.WriteArray(len(pairs))
	for _, v := range pairs {
		conn.WriteBulkString(v)
	}
}
