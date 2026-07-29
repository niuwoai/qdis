package redis

import (
	"testing"
)

// captureConn 记录命令写回的响应，供断言使用。
type captureConn struct {
	replayConn
	reply  string
	isNull bool
}

func (c *captureConn) WriteError(msg string)       { c.reply = msg }
func (c *captureConn) WriteString(str string)      { c.reply = str }
func (c *captureConn) WriteBulkString(bulk string) { c.reply = bulk }

// WriteBulk 必须也收下：GET 等命令改成零拷贝写出后走的是这条，
// 桩里缺了它回复会被静默丢掉，测试就会为了错误的理由变红或变绿。
func (c *captureConn) WriteBulk(bulk []byte) { c.reply = string(bulk) }
func (c *captureConn) WriteInt(n int)        { c.reply = itoa(n) }
func (c *captureConn) WriteInt64(n int64)    { c.reply = itoa(int(n)) }
func (c *captureConn) WriteNull()            { c.isNull = true }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	if neg {
		return "-" + string(b)
	}
	return string(b)
}

func newTestServer(t *testing.T) (*Server, *TenantStore, *RedisDB) {
	t.Helper()
	m := NewTenantManager()
	if err := m.CreateTenant("t", "p", 1<<30, 1<<20, 1<<20); err != nil {
		t.Fatalf("创建租户失败: %v", err)
	}
	tenant, err := m.GetTenant("t")
	if err != nil {
		t.Fatalf("获取租户失败: %v", err)
	}
	t.Cleanup(func() { _ = m.DeleteTenant("t") })
	return NewServer(":0", m), tenant, tenant.GetDB(0)
}

// run 执行一条命令并返回响应内容与是否为 nil
func run(s *Server, tenant *TenantStore, db *RedisDB, cmd string, args ...string) (string, bool) {
	c := &captureConn{}
	s.routeCommand(c, tenant, db, cmd, args)
	return c.reply, c.isNull
}

// mustList 直接取列表容器供断言使用；不存在时返回空列表。
// 调用方需自行保证此刻没有并发写（各用例均在写入完成后读取）。
func mustList(db *RedisDB, key string) *List {
	if l, ok := db.listVal(key); ok {
		return l
	}
	return NewList()
}
