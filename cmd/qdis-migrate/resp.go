package main

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/redcon"
	"qlite-redis/config"
)

// 只有本地定义的错误码可以进入报告。服务端的错误帧可能包含键、值或认证信息。
type issue string

func (e issue) Error() string { return string(e) }

const (
	badReply       issue = "invalid_reply"
	tooLarge       issue = "size_limit"
	requestFailed  issue = "request_failed"
	maxBytes             = 32 << 20
	maxElements          = 500_000
	maxDepth             = 6
	commandTimeout       = 15 * time.Second
)

// 只使用 RESP2，空 bulk 和 null 必须区分。对整个回复累计限制字节、元素和递归深度。
type reply struct {
	kind byte
	text string
	num  int64
	list []reply
}

type budget struct{ bytes, elements int }

func (b *budget) read(r *bufio.Reader, depth int) (reply, error) {
	if depth > maxDepth || b.elements <= 0 {
		return reply{}, tooLarge
	}
	b.elements--
	line, err := r.ReadSlice('\n')
	if err != nil {
		return reply{}, requestFailed
	}
	b.bytes -= len(line)
	if len(line) < 3 || line[len(line)-2] != '\r' || b.bytes < 0 {
		return reply{}, badReply
	}
	v := reply{kind: line[0]}
	if v.kind == '-' {
		return reply{}, issue("server_rejected")
	}
	data := string(line[1 : len(line)-2])
	if v.kind == '+' {
		v.text = data
		return v, nil
	}
	n, err := strconv.ParseInt(data, 10, 64)
	if err != nil {
		return reply{}, badReply
	}
	if v.kind == ':' {
		v.num = n
		return v, nil
	}
	if (v.kind != '$' && v.kind != '*') || n < -1 {
		return reply{}, badReply
	}
	if n == -1 {
		return reply{}, nil
	}
	if v.kind == '$' {
		if n > int64(b.bytes)-2 {
			return reply{}, tooLarge
		}
		b.bytes -= int(n) + 2
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return reply{}, requestFailed
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return reply{}, badReply
		}
		v.text = string(buf[:n])
		return v, nil
	}
	if n > int64(b.elements) {
		return reply{}, tooLarge
	}
	v.list = make([]reply, n)
	for i := range v.list {
		v.list[i], err = b.read(r, depth+1)
		if err != nil {
			return reply{}, err
		}
	}
	return v, nil
}

func (v reply) fields() (map[string]reply, error) {
	if v.kind != '*' || len(v.list)%2 != 0 {
		return nil, badReply
	}
	m := make(map[string]reply, len(v.list)/2)
	for i := 0; i < len(v.list); i += 2 {
		key := v.list[i]
		if _, dup := m[key.text]; dup || key.kind != '$' {
			return nil, badReply
		}
		m[key.text] = v.list[i+1]
	}
	return m, nil
}

type command func(...string) (reply, error)

func (call command) expectOK(args ...string) error {
	v, err := call(args...)
	if err != nil {
		return err
	}
	if v.kind != '+' || v.text != "OK" {
		return badReply
	}
	return nil
}

func (call command) integer(args ...string) (int64, error) {
	v, err := call(args...)
	if err != nil {
		return 0, err
	}
	if v.kind != ':' {
		return 0, badReply
	}
	return v.num, nil
}

type endpoint struct {
	addr, user, password string
	db                   int
}

func local(addr string) bool {
	ap, err := netip.ParseAddrPort(addr)
	return err == nil && ap.Port() != 0 && ap.Addr().Zone() == "" && ap.Addr().IsLoopback() && ap.String() == addr
}

func connect(ep endpoint, side string, qps int) (command, func() error, error) {
	if !local(ep.addr) {
		return nil, nil, issue("loopback_required")
	}
	conn, err := net.DialTimeout("tcp", ep.addr, commandTimeout)
	if err != nil {
		return nil, nil, issue(side + "_connect_failed")
	}
	r := bufio.NewReader(conn)
	var next time.Time
	call := command(func(args ...string) (reply, error) {
		// 命令名由本工具固定，绝不记录其余参数。
		prefix := side + "_" + strings.ToLower(args[0]) + "_"
		time.Sleep(time.Until(next))
		next = time.Now().Add(time.Second / time.Duration(qps))
		if err := conn.SetDeadline(time.Now().Add(commandTimeout)); err != nil {
			return reply{}, issue(prefix + "deadline_failed")
		}
		packet := redcon.AppendArray(nil, len(args))
		for _, arg := range args {
			packet = redcon.AppendBulkString(packet, arg)
		}
		if _, err := conn.Write(packet); err != nil {
			return reply{}, issue(prefix + "send_failed")
		}
		b := budget{bytes: maxBytes, elements: maxElements}
		v, err := b.read(r, 0)
		if err != nil {
			return reply{}, issue(prefix + code(err))
		}
		return v, nil
	})
	if ep.password != "" {
		err = call.expectOK("AUTH", ep.user, ep.password)
	}
	if err == nil {
		err = call.expectOK("SELECT", strconv.Itoa(ep.db))
	}
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return call, conn.Close, nil
}

func code(err error) string {
	var e issue
	if errors.As(err, &e) {
		return string(e)
	}
	return "unexpected_failure"
}

// QDis 也返回 redis_version 7.0.0，必须先检查 qlite_version。
func identify(call command, kind string, target bool) (bool, error) {
	v, err := call("INFO")
	if err != nil {
		return false, err
	}
	if v.kind != '$' {
		return false, badReply
	}
	info := map[string]string{}
	for _, line := range strings.Split(v.text, "\r\n") {
		if k, value, ok := strings.Cut(line, ":"); ok {
			info[k] = value
		}
	}
	version, qdis := info["qlite_version"]
	if kind == "qdis" {
		if !qdis || (version != config.Version && version != "1.17.0-rc3") {
			return false, issue("qdis_version_required")
		}
		if target && (info["role"] != "master" || info["maxmemory_policy"] != "noeviction") {
			return false, issue("target_requires_master_noeviction")
		}
		return false, nil
	}
	parts := strings.Split(info["redis_version"], ".")
	if qdis || len(parts) != 3 || parts[0] != "7" || info["redis_mode"] != "standalone" {
		return false, issue("standalone_redis7_required")
	}
	minor, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return false, issue("standalone_redis7_required")
	}
	return minor >= 4, nil // Redis 7.4 起还要检查哈希字段级过期时间。
}
