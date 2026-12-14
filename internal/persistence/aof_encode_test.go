package persistence

import (
	"encoding/json"
	"reflect"
	"testing"
)

// TestAppendEntryLineRoundTrip 是手写序列化的核心护栏：
// 输出必须能被 json.Unmarshal 还原成逐字段相同的条目——重放、复制流、
// 与旧文件混排都依赖这一点。用标准库反序列化当裁判，覆盖转义的全部分支。
func TestAppendEntryLineRoundTrip(t *testing.T) {
	cases := []AOFEntry{
		{Type: "redis", AtUnixNano: 1753760000000000000, InstanceID: "t1", DB: 3,
			Command: "SET", Args: []string{"key", "value"}},
		{Type: "redis", AtUnixNano: 1, InstanceID: "t1", Command: "DEL", Args: []string{"k"}},
		// 空 Args 与零值字段（omitempty 分支）
		{Type: "tenant_delete", AtUnixNano: 42, InstanceID: "gone"},
		{Type: "tenant_create", AtUnixNano: 7, InstanceID: "t2", Password: "p@ss",
			MemoryLimitBytes: 1 << 30, QPSLimit: 500, TPSLimit: 100, StorageMode: "disk_kv"},
		// 需要转义的字符串：引号、反斜杠、控制字符、换行
		{Type: "redis", AtUnixNano: 9, InstanceID: "t1", Command: "SET",
			Args: []string{`he said "hi"`, `back\slash`, "line1\nline2", "tab\there", "\x00\x01"}},
		// HTML 敏感字符（旧实现会转义为 < 等，回退路径保持一致）
		{Type: "redis", AtUnixNano: 10, InstanceID: "t1", Command: "SET",
			Args: []string{"<script>", "a&b", "x>y"}},
		// 非 ASCII（UTF-8 中文、emoji）与非法 UTF-8 序列
		{Type: "redis", AtUnixNano: 11, InstanceID: "租户", Command: "SET",
			Args: []string{"键", "值🚀", string([]byte{0xff, 0xfe, 'a'})}},
		// 空字符串参数
		{Type: "redis", AtUnixNano: 12, InstanceID: "t1", Command: "SET", Args: []string{"k", ""}},
		// 负数与大数
		{Type: "tenant_update", AtUnixNano: -1, InstanceID: "t1", MemoryLimitBytes: -5},
	}

	for i, e := range cases {
		line := appendEntryLine(nil, &e)
		if line[len(line)-1] != '\n' {
			t.Fatalf("case %d: 行必须以换行结尾", i)
		}

		encoded, err := json.Marshal(e)
		if err != nil {
			t.Fatalf("case %d: 序列化失败: %v", i, err)
		}
		for _, data := range [][]byte{line, encoded} {
			var got AOFEntry
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("case %d: 解码失败: %v", i, err)
			}
			// 必须逐字节等于原输入，尤其不能把非法 UTF-8 替换成 U+FFFD。
			if !reflect.DeepEqual(got, e) {
				t.Fatalf("case %d: 往返后记录与原始输入不一致", i)
			}
		}
	}
}

func TestAOFEntryReadsLegacyAndRejectsCorruptBinary(t *testing.T) {
	var entry AOFEntry
	legacy := `{"type":"redis","command":"SET","args":["YQ==","\u0000"]}`
	if err := json.Unmarshal([]byte(legacy), &entry); err != nil || !reflect.DeepEqual(entry.Args, []string{"YQ==", "\x00"}) {
		t.Fatalf("旧版参数必须按字面值读取: %v", err)
	}
	for _, bad := range []string{
		`{"version":3,"type":"redis"}`,
		`{"type":"redis","args_b64":["YQ=="]}`,
		`{"version":2,"type":"redis","args_b64":["!"]}`,
		`{"version":2,"type":"redis","args_b64":[null]}`,
		`{"version":2,"type":"redis","args":["a"],"args_b64":["YQ=="]}`,
	} {
		if err := json.Unmarshal([]byte(bad), &entry); err == nil {
			t.Fatal("错误的版本或参数编码应拒绝重放")
		}
	}
}

// 验证 ASCII 快路径的字段和 JSON 表示，并独立于 MarshalJSON 实现。
func TestAppendEntryLineMatchesStdlibBytes(t *testing.T) {
	e := AOFEntry{Type: "redis", AtUnixNano: 123456789, InstanceID: "tenant-1",
		DB: 5, Command: "LPUSH", Args: []string{"queue", "job-1", "job-2"}}
	got := appendEntryLine(nil, &e)
	type fields AOFEntry
	want, err := json.Marshal(struct {
		Version int `json:"version"`
		fields
	}{aofEntryVersion, fields(e)})
	if err != nil {
		t.Fatal(err)
	}
	want = append(want, '\n')
	if string(got) != string(want) {
		t.Fatalf("ASCII 快路径应与标准库逐字节一致\n手写=%s标准=%s", got, want)
	}
}

func BenchmarkAppendEntryLine(b *testing.B) {
	e := AOFEntry{Type: "redis", AtUnixNano: 1753760000000000000, InstanceID: "tenant-1",
		DB: 0, Command: "SET", Args: []string{"key:12345", "value-payload-64-bytes-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}
	buf := make([]byte, 0, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = appendEntryLine(buf[:0], &e)
	}
}

func BenchmarkJSONMarshalEntry(b *testing.B) {
	e := AOFEntry{Type: "redis", AtUnixNano: 1753760000000000000, InstanceID: "tenant-1",
		DB: 0, Command: "SET", Args: []string{"key:12345", "value-payload-64-bytes-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(e)
	}
}
