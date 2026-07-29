package redis

import "strconv"

// replyCapture 把命令的 RESP 回复收集成内存里的值，供 Lua 的 redis.call 使用。
//
// 命令实现只会往 redcon.Conn 上写，没有「返回值」这个概念，所以脚本要拿到
// 结果就得有个假连接把回复接住。数组是流式写出的（先 WriteArray(n) 再写 n 个
// 元素，且可以嵌套），因此这里用一个栈来还原嵌套结构。
type replyCapture struct {
	replayConn

	root   []respValue
	stack  []replyFrame
	errMsg string

	// effCmd/effArgs 让脚本内的 SPOP 这类随机写命令也能把确定形式
	// 传给 AOF，与普通路径上的 trackingConn 作用相同
	effCmd  string
	effArgs []string
}

type replyFrame struct {
	remaining int
	items     []respValue
}

const (
	respNil = iota
	respInt
	respBulk
	respStatus
	respError
	respArray
)

type respValue struct {
	typ int
	str string
	num int64
	arr []respValue
}

// setEffect 实现 effectRecorder：脚本里的 SPOP 这类随机写命令
// 同样要把确定形式传给 AOF，否则主从会在随机结果上分叉。
func (c *replyCapture) setEffect(cmd string, args []string) {
	c.effCmd, c.effArgs = cmd, args
}

// mustNotBlock 实现 nonBlockingConn：脚本执行期间持有屏障写锁与 AOF 锁，
// 阻塞命令必须退化成非阻塞形式。
func (c *replyCapture) mustNotBlock() bool { return true }

// value 返回捕获到的顶层回复；没有回复时按 nil 处理。
func (c *replyCapture) value() respValue {
	if len(c.root) == 0 {
		return respValue{typ: respNil}
	}
	return c.root[0]
}

// push 收入一个完成的值，并把因此填满的数组逐层收口。
func (c *replyCapture) push(v respValue) {
	if len(c.stack) == 0 {
		c.root = append(c.root, v)
		return
	}
	top := &c.stack[len(c.stack)-1]
	top.items = append(top.items, v)
	top.remaining--

	for len(c.stack) > 0 && c.stack[len(c.stack)-1].remaining == 0 {
		done := c.stack[len(c.stack)-1]
		c.stack = c.stack[:len(c.stack)-1]
		arr := respValue{typ: respArray, arr: done.items}
		if len(c.stack) == 0 {
			c.root = append(c.root, arr)
			return
		}
		parent := &c.stack[len(c.stack)-1]
		parent.items = append(parent.items, arr)
		parent.remaining--
	}
}

func (c *replyCapture) WriteError(msg string) {
	// 只记第一条错误：命令实现在报错后通常直接返回，后面不会再写
	if c.errMsg == "" {
		c.errMsg = msg
	}
	c.push(respValue{typ: respError, str: msg})
}

func (c *replyCapture) WriteString(s string)     { c.push(respValue{typ: respStatus, str: s}) }
func (c *replyCapture) WriteBulkString(s string) { c.push(respValue{typ: respBulk, str: s}) }
func (c *replyCapture) WriteBulk(b []byte)       { c.push(respValue{typ: respBulk, str: string(b)}) }
func (c *replyCapture) WriteInt(n int)           { c.push(respValue{typ: respInt, num: int64(n)}) }
func (c *replyCapture) WriteInt64(n int64)       { c.push(respValue{typ: respInt, num: n}) }
func (c *replyCapture) WriteUint64(n uint64)     { c.push(respValue{typ: respInt, num: int64(n)}) }
func (c *replyCapture) WriteNull()               { c.push(respValue{typ: respNil}) }

func (c *replyCapture) WriteArray(n int) {
	if n < 0 {
		c.push(respValue{typ: respNil})
		return
	}
	if n == 0 {
		c.push(respValue{typ: respArray})
		return
	}
	c.stack = append(c.stack, replyFrame{remaining: n, items: make([]respValue, 0, n)})
}

// WriteRaw 收下直接写出的 RESP 字节。
//
// 空回复的两种裸写形式必须识别出来：BLPOP 空手而归时走的是
// writeNullArray（裸写 "*-1\r\n"），当成普通字符串收下的话，
// 脚本里 `if v == false` 永远不成立——一个静默的语义错误。
func (c *replyCapture) WriteRaw(b []byte) {
	switch string(b) {
	case "*-1\r\n", "$-1\r\n", "_\r\n":
		c.push(respValue{typ: respNil})
	default:
		c.push(respValue{typ: respBulk, str: string(b)})
	}
}

func (c *replyCapture) WriteAny(v any) {
	switch t := v.(type) {
	case nil:
		c.WriteNull()
	case string:
		c.WriteBulkString(t)
	case []byte:
		c.WriteBulk(t)
	case int:
		c.WriteInt(t)
	case int64:
		c.WriteInt64(t)
	default:
		c.WriteBulkString(strconv.FormatInt(0, 10))
	}
}
