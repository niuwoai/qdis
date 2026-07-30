package redis

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/tidwall/redcon"
)

// AOFLogger 记录成功的写命令。
//
// RLock/RUnlock 是顺序屏障的读锁：它只与控制面变更（建/删/改租户、rewrite）
// 互斥，不同租户的数据命令可以同时持有。单个租户内部的顺序由
// TenantStore.aofMu 保证，不依赖这里。
type AOFLogger interface {
	RLock()
	RUnlock()
	AppendRedis(instanceID string, db int, command string, args []string) error
}

// ReplayCommand 回放一条 Redis 写命令。
func ReplayCommand(manager *TenantManager, instanceID string, dbIndex int, command string, args []string) error {
	tenant, err := manager.GetTenant(instanceID)
	if err != nil {
		return err
	}
	conn := &replayConn{}
	setConnCtx(conn, &connCtx{instanceID: instanceID, authenticated: true, selectedDB: dbIndex, remoteAddr: "127.0.0.1:0"})
	defer removeConnCtx(conn)

	s := NewServer(":0", manager)
	db := tenant.GetDB(dbIndex)
	s.routeCommand(conn, tenant, db, command, args)
	if conn.err != "" {
		return errors.New(conn.err)
	}
	return nil
}

type trackingConn struct {
	redcon.Conn
	hadError bool

	// effCmd/effArgs 非空时替代原始命令写入 AOF/复制流。
	// 供 SPOP 这类结果不确定的写命令把实际效果固化成确定形式
	//（SPOP → SREM 实际弹出的成员），保证重放与从节点收敛。
	effCmd  string
	effArgs []string
}

// effectRecorder 由能记录「等效确定性写命令」的连接实现。
//
// 抽成接口而不是直接断言 *trackingConn：脚本执行时命令写到的是 captureConn，
// 断言会静默失败——SPOP 照常返回结果，效果却没进 AOF，主从由此分叉，
// 而且分叉的是随机弹出的成员，抽查很难发现。
type effectRecorder interface {
	setEffect(cmd string, args []string)
}

func (c *trackingConn) setEffect(cmd string, args []string) {
	c.effCmd, c.effArgs = cmd, args
}

// resp3Enabled 把协议版本从被包装的连接透出来。
// 不转发的话，写命令因为多了这层包装会全部退回 RESP2 的输出形态。
func (c *trackingConn) resp3Enabled() bool {
	m, ok := c.Conn.(resp3Marker)
	return ok && m.resp3Enabled()
}

// recordEffect 把等效写命令记到连接上（若该连接支持记录）。
func recordEffect(conn redcon.Conn, cmd string, args []string) {
	if er, ok := conn.(effectRecorder); ok {
		er.setEffect(cmd, args)
	}
}

// effectNoop 是「这条写命令什么都没改，别往 AOF 里记」的标记。
//
// LMPOP 全空返回 nil 时需要它：命令本身声明为写命令，通用路径会照记不误，
// 而原样记下 LMPOP 又违背「多键弹出必须固化成确定形式」的前提。
// 命令名里不可能出现空格，拿它当标记不会与真命令撞车。
const effectNoop = "-noop-"

// suppressEffect 声明本次调用没有产生任何需要落盘的改动。
func suppressEffect(conn redcon.Conn) {
	recordEffect(conn, effectNoop, nil)
}

// nonBlockingConn 由「绝不能阻塞」的执行上下文实现。
//
// 事务靠连接上的 inMulti 标记判断，脚本没有连接上下文，必须自己表态：
// 脚本执行期间持着事务屏障写锁与 AOF 顺序锁，一个 BLPOP 阻塞下去
// 就是把整个租户挂死，直到超时甚至永远。
type nonBlockingConn interface {
	mustNotBlock() bool
}

// shouldNotBlock 判断当前执行上下文是否禁止阻塞（事务内或脚本内）。
func shouldNotBlock(conn redcon.Conn) bool {
	if nb, ok := conn.(nonBlockingConn); ok && nb.mustNotBlock() {
		return true
	}
	tx := getConnCtx(conn).tx
	return tx != nil && tx.inMulti
}

func (c *trackingConn) WriteError(msg string) {
	c.hadError = true
	c.Conn.WriteError(msg)
}

type replayConn struct {
	ctx interface{}
	err string
}

func (c *replayConn) RemoteAddr() string             { return "127.0.0.1:0" }
func (c *replayConn) Close() error                   { return nil }
func (c *replayConn) WriteError(msg string)          { c.err = msg }
func (c *replayConn) WriteString(string)             {}
func (c *replayConn) WriteBulk([]byte)               {}
func (c *replayConn) WriteBulkString(string)         {}
func (c *replayConn) WriteInt(int)                   {}
func (c *replayConn) WriteInt64(int64)               {}
func (c *replayConn) WriteUint64(uint64)             {}
func (c *replayConn) WriteArray(int)                 {}
func (c *replayConn) WriteNull()                     {}
func (c *replayConn) WriteRaw([]byte)                {}
func (c *replayConn) WriteAny(interface{})           {}
func (c *replayConn) Context() interface{}           { return c.ctx }
func (c *replayConn) SetContext(v interface{})       { c.ctx = v }
func (c *replayConn) SetReadBuffer(int)              {}
func (c *replayConn) Detach() redcon.DetachedConn    { return nil }
func (c *replayConn) ReadPipeline() []redcon.Command { return nil }
func (c *replayConn) PeekPipeline() []redcon.Command { return nil }
func (c *replayConn) NetConn() net.Conn              { return nil }

func cloneArgs(args []string) []string {
	out := make([]string, len(args))
	copy(out, args)
	return out
}

func marshalAOFLine(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func replayError(line int, err error) error {
	return fmt.Errorf("aof replay line %d: %w", line, err)
}

func nowUnixNano() int64 {
	return time.Now().UnixNano()
}
