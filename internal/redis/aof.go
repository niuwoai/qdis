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
