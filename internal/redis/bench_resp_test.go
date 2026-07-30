package redis

import (
	"testing"

	"github.com/tidwall/redcon"
)

// repeatingRESPReader 模拟无 Pipeline 客户端：每次底层读取只交付一条完整命令。
// 这能把网络抖动排除在外，单独盯住 redcon 的 RESP 解帧成本与分配数。
type repeatingRESPReader struct {
	frame []byte
	pos   int
}

func (r *repeatingRESPReader) Read(dst []byte) (int, error) {
	n := copy(dst, r.frame[r.pos:])
	r.pos += n
	if r.pos == len(r.frame) {
		r.pos = 0
	}
	return n, nil
}

type chunkRESPReader struct {
	chunks [][]byte
}

func (r *chunkRESPReader) Read(dst []byte) (int, error) {
	chunk := r.chunks[0]
	r.chunks = r.chunks[1:]
	return copy(dst, chunk), nil
}

func TestRESPReaderScratchHandlesLargePipelineAndReuse(t *testing.T) {
	var pipeline []byte
	for i := 0; i < 40; i++ {
		pipeline = redcon.AppendArray(pipeline, 2)
		pipeline = redcon.AppendBulkString(pipeline, "GET")
		pipeline = redcon.AppendBulkString(pipeline, "pipeline-key")
	}
	var next []byte
	next = redcon.AppendArray(next, 3)
	next = redcon.AppendBulkString(next, "SET")
	next = redcon.AppendBulkString(next, "next-key")
	next = redcon.AppendBulkString(next, "value")

	rd := redcon.NewReader(&chunkRESPReader{chunks: [][]byte{pipeline, next}})
	cmds, err := rd.ReadCommands()
	if err != nil {
		t.Fatal(err)
	}
	if len(cmds) != 40 {
		t.Fatalf("pipeline commands = %d, want 40", len(cmds))
	}
	for i, cmd := range cmds {
		if len(cmd.Args) != 2 || string(cmd.Args[0]) != "GET" || string(cmd.Args[1]) != "pipeline-key" {
			t.Fatalf("pipeline command %d corrupted: %#v", i, cmd.Args)
		}
	}

	cmds, err = rd.ReadCommands()
	if err != nil {
		t.Fatal(err)
	}
	if len(cmds) != 1 || len(cmds[0].Args) != 3 ||
		string(cmds[0].Args[0]) != "SET" ||
		string(cmds[0].Args[1]) != "next-key" ||
		string(cmds[0].Args[2]) != "value" {
		t.Fatalf("reader scratch reuse corrupted next command: %#v", cmds)
	}
}

func TestRESPReaderSteadyP1StreamDoesNotAllocateAfterWarmup(t *testing.T) {
	frame := []byte("*2\r\n$3\r\nGET\r\n$8\r\nkey:0001\r\n")
	rd := redcon.NewReader(&repeatingRESPReader{frame: frame})

	// 先跨过至少两个 4KiB 边界；旧实现会在这里周期性重建 8KiB 缓冲，
	// allocs/op 因比例很低会显示为 0，但 B/op 仍有约 53 字节。
	for i := 0; i < 400; i++ {
		if _, err := rd.ReadCommands(); err != nil {
			t.Fatal(err)
		}
	}
	allocs := testing.AllocsPerRun(1000, func() {
		cmds, err := rd.ReadCommands()
		if err != nil || len(cmds) != 1 {
			t.Fatalf("unexpected read: commands=%d err=%v", len(cmds), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("steady P=1 RESP reads allocate %.3f objects/op, want 0", allocs)
	}
}

func benchmarkRESPReadSingle(b *testing.B, frame string, wantArgs int) {
	b.Helper()
	rd := redcon.NewReader(&repeatingRESPReader{frame: []byte(frame)})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cmds, err := rd.ReadCommands()
		if err != nil {
			b.Fatal(err)
		}
		if len(cmds) != 1 || len(cmds[0].Args) != wantArgs {
			b.Fatalf("unexpected commands: %#v", cmds)
		}
	}
}

func BenchmarkRESPReadSingleGET(b *testing.B) {
	benchmarkRESPReadSingle(b, "*2\r\n$3\r\nGET\r\n$8\r\nkey:0001\r\n", 2)
}

func BenchmarkRESPReadSingleSET(b *testing.B) {
	benchmarkRESPReadSingle(b, "*3\r\n$3\r\nSET\r\n$8\r\nkey:0001\r\n$3\r\n123\r\n", 3)
}
