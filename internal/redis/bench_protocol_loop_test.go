package redis

import (
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tidwall/redcon"
)

const protocolBenchValueBytes = 256

type encodedBenchConn struct {
	replayConn
	writer *redcon.Writer
}

func (c *encodedBenchConn) WriteError(msg string)       { c.writer.WriteError(msg) }
func (c *encodedBenchConn) WriteString(msg string)      { c.writer.WriteString(msg) }
func (c *encodedBenchConn) WriteBulk(bulk []byte)       { c.writer.WriteBulk(bulk) }
func (c *encodedBenchConn) WriteBulkString(bulk string) { c.writer.WriteBulkString(bulk) }
func (c *encodedBenchConn) WriteInt(n int)              { c.writer.WriteInt(n) }
func (c *encodedBenchConn) WriteInt64(n int64)          { c.writer.WriteInt64(n) }
func (c *encodedBenchConn) WriteUint64(n uint64)        { c.writer.WriteUint64(n) }
func (c *encodedBenchConn) WriteArray(n int)            { c.writer.WriteArray(n) }
func (c *encodedBenchConn) WriteNull()                  { c.writer.WriteNull() }
func (c *encodedBenchConn) WriteRaw(raw []byte)         { c.writer.WriteRaw(raw) }
func (c *encodedBenchConn) WriteAny(v interface{})      { c.writer.WriteAny(v) }

func appendCommand(args ...string) []byte {
	var frame []byte
	frame = redcon.AppendArray(frame, len(args))
	for _, arg := range args {
		frame = redcon.AppendBulkString(frame, arg)
	}
	return frame
}

func newProtocolCoreBench(b *testing.B, command string) (*Server, *encodedBenchConn, *redcon.Reader) {
	b.Helper()
	manager := NewTenantManager()
	if err := manager.CreateTenant("protocol", "p", 1<<40, 1<<30, 1<<30); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(manager.Close)

	server := NewServer(":0", manager)
	conn := &encodedBenchConn{writer: redcon.NewWriter(io.Discard)}
	conn.ctx = &connCtx{
		instanceID:    "protocol",
		authenticated: true,
		remoteAddr:    "127.0.0.1:0",
		id:            int(connSeq.Add(1)),
	}

	value := strings.Repeat("x", protocolBenchValueBytes)
	var frame []byte
	switch command {
	case "GET":
		tenant, err := manager.GetTenant("protocol")
		if err != nil {
			b.Fatal(err)
		}
		server.routeCommand(conn, tenant, tenant.GetDB(0), "SET", []string{"bench-key", value})
		if err := conn.writer.Flush(); err != nil {
			b.Fatal(err)
		}
		frame = appendCommand("GET", "bench-key")
	case "SET":
		frame = appendCommand("SET", "bench-key", value)
	default:
		b.Fatalf("unsupported command %q", command)
	}
	return server, conn, redcon.NewReader(&repeatingRESPReader{frame: frame})
}

func benchmarkProtocolCoreP1(b *testing.B, command string) {
	b.Helper()
	server, conn, reader := newProtocolCoreBench(b, command)

	// 把 reader/writer/SET 首次建 key 的一次性分配移出计时区间。
	commands, err := reader.ReadCommands()
	if err != nil {
		b.Fatal(err)
	}
	server.dispatch(conn, commands[0])
	if err := conn.writer.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		commands, err := reader.ReadCommands()
		if err != nil {
			b.Fatal(err)
		}
		server.dispatch(conn, commands[0])
		if err := conn.writer.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

// ProtocolCore 覆盖 redcon 解析、QLite dispatch、响应编码和 Flush，
// 底层写到 io.Discard；与 TCP 版本相减即可看到 socket/netpoll 的量级。
func BenchmarkProtocolCoreP1GET(b *testing.B) { benchmarkProtocolCoreP1(b, "GET") }
func BenchmarkProtocolCoreP1SET(b *testing.B) { benchmarkProtocolCoreP1(b, "SET") }

func BenchmarkRESPWriteP1GET256(b *testing.B) {
	writer := redcon.NewWriter(io.Discard)
	value := []byte(strings.Repeat("x", protocolBenchValueBytes))
	writer.WriteBulk(value)
	if err := writer.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		writer.WriteBulk(value)
		if err := writer.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRESPWriteP1SET(b *testing.B) {
	writer := redcon.NewWriter(io.Discard)
	writer.WriteString("OK")
	if err := writer.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		writer.WriteString("OK")
		if err := writer.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func startProtocolTCPBenchServer(b *testing.B, value string) (string, func()) {
	b.Helper()
	manager := NewTenantManager()
	if err := manager.CreateTenant("protocol-tcp", "p", 1<<40, 1<<30, 1<<30); err != nil {
		b.Fatal(err)
	}
	server := NewServer(":0", manager)
	tenant, err := manager.GetTenant("protocol-tcp")
	if err != nil {
		b.Fatal(err)
	}
	server.routeCommand(&replayConn{}, tenant, tenant.GetDB(0), "SET", []string{"bench-key", value})

	redisServer := redcon.NewServer(":0", server.handleCommand,
		func(conn redcon.Conn) bool {
			setConnCtx(conn, &connCtx{
				instanceID:    "protocol-tcp",
				authenticated: true,
				remoteAddr:    conn.RemoteAddr(),
				id:            int(connSeq.Add(1)),
			})
			return true
		},
		func(conn redcon.Conn, _ error) {
			removeConnCtx(conn)
		},
	)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Skipf("loopback TCP benchmark unavailable: %v", err)
		return "", func() {}
	}
	done := make(chan error, 1)
	go func() {
		done <- redisServer.Serve(listener)
	}()

	stop := func() {
		_ = redisServer.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			b.Error("redcon benchmark server did not stop")
		}
		manager.Close()
	}
	return listener.Addr().String(), stop
}

func runFixedClientSessions(b *testing.B, clients int, session func(int) error) {
	b.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	wg.Add(clients)
	for client := 0; client < clients; client++ {
		n := b.N / clients
		if client < b.N%clients {
			n++
		}
		go func() {
			defer wg.Done()
			if err := session(n); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		b.Error(err)
	}
}

func writeFull(conn net.Conn, frame []byte) error {
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return err
		}
		frame = frame[n:]
	}
	return nil
}

func benchmarkProtocolTCPP1(b *testing.B, command string) {
	b.Helper()
	value := strings.Repeat("x", protocolBenchValueBytes)
	address, stop := startProtocolTCPBenchServer(b, value)
	defer stop()

	var frame, response []byte
	switch command {
	case "GET":
		frame = appendCommand("GET", "bench-key")
		response = redcon.AppendBulkString(response, value)
	case "SET":
		frame = appendCommand("SET", "bench-key", value)
		response = redcon.AppendString(response, "OK")
	default:
		b.Fatalf("unsupported command %q", command)
	}

	b.ReportAllocs()
	b.ResetTimer()
	runFixedClientSessions(b, protocolBenchClients, func(n int) error {
		conn, err := net.Dial("tcp", address)
		if err != nil {
			return err
		}
		defer conn.Close()
		reply := make([]byte, len(response))
		for i := 0; i < n; i++ {
			if err := writeFull(conn, frame); err != nil {
				return err
			}
			if _, err := io.ReadFull(conn, reply); err != nil {
				return err
			}
		}
		return nil
	})
}

// ProtocolTCP 使用 50 条真实 loopback TCP 连接逐条 request/response，
// 保持 P=1；它同时包含 socket syscall、netpoll 唤醒与 goroutine 调度。
func BenchmarkProtocolTCPP1GET50(b *testing.B) { benchmarkProtocolTCPP1(b, "GET") }
func BenchmarkProtocolTCPP1SET50(b *testing.B) { benchmarkProtocolTCPP1(b, "SET") }
