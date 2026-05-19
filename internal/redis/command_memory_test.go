package redis

import (
	"net"
	"testing"

	"github.com/tidwall/redcon"
)

type mockConn struct {
	err  string
	ctx  interface{}
	ints []int
}

func (c *mockConn) RemoteAddr() string             { return "127.0.0.1:12345" }
func (c *mockConn) Close() error                   { return nil }
func (c *mockConn) WriteError(msg string)          { c.err = msg }
func (c *mockConn) WriteString(string)             {}
func (c *mockConn) WriteBulk([]byte)               {}
func (c *mockConn) WriteBulkString(string)         {}
func (c *mockConn) WriteInt(v int)                 { c.ints = append(c.ints, v) }
func (c *mockConn) WriteInt64(int64)               {}
func (c *mockConn) WriteUint64(uint64)             {}
func (c *mockConn) WriteArray(int)                 {}
func (c *mockConn) WriteNull()                     {}
func (c *mockConn) WriteRaw([]byte)                {}
func (c *mockConn) WriteAny(interface{})           {}
func (c *mockConn) Context() interface{}           { return c.ctx }
func (c *mockConn) SetContext(v interface{})       { c.ctx = v }
func (c *mockConn) SetReadBuffer(int)              {}
func (c *mockConn) Detach() redcon.DetachedConn    { return nil }
func (c *mockConn) ReadPipeline() []redcon.Command { return nil }
func (c *mockConn) PeekPipeline() []redcon.Command { return nil }
func (c *mockConn) NetConn() net.Conn              { return nil }

func TestWriteCommandsDoNotMutateOnMemoryLimit(t *testing.T) {
	cases := []struct {
		name string
		run  func(*Server, redcon.Conn, *TenantStore, *RedisDB)
	}{
		{
			name: "SET",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdSet(conn, tenant, db, []string{"k", "value"})
			},
		},
		{
			name: "MSET",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdMSet(conn, tenant, db, []string{"k", "value"})
			},
		},
		{
			name: "HSET",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdHSet(conn, tenant, db, []string{"k", "f", "value"})
			},
		},
		{
			name: "LPUSH",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdLPush(conn, tenant, db, []string{"k", "value"})
			},
		},
		{
			name: "RPUSH",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdRPush(conn, tenant, db, []string{"k", "value"})
			},
		},
		{
			name: "SADD",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdSAdd(conn, tenant, db, []string{"k", "member"})
			},
		},
		{
			name: "ZADD",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdZAdd(conn, tenant, db, []string{"k", "1", "member"})
			},
		},
		{
			name: "XADD",
			run: func(s *Server, conn redcon.Conn, tenant *TenantStore, db *RedisDB) {
				s.cmdXAdd(conn, tenant, db, []string{"k", "*", "f", "value"})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tenant := NewTenantStore("tenant-a", "secret", 1, 100, 100)
			db := tenant.GetDB(0)
			conn := &mockConn{}
			s := NewServer(":0", NewTenantManager())

			tc.run(s, conn, tenant, db)

			if conn.err != "ERR memory limit exceeded" {
				t.Fatalf("error = %q, want memory limit error", conn.err)
			}
			if got := db.GetKeyCount(); got != 0 {
				t.Fatalf("key count = %d, want 0 after failed write", got)
			}
			if got := tenant.GetUsedBytes(); got != 0 {
				t.Fatalf("used bytes = %d, want 0 after failed write", got)
			}
		})
	}
}
