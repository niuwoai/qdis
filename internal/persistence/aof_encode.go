package persistence

import (
	"encoding/json"
	"strconv"
	"unicode/utf8"
)

// 手写的 AOF 行序列化。
//
// AOF 追加位于每条写命令的必经之路。组提交消掉系统调用后，剩余成本的
// 大头就是 encoding/json 的反射编码（每条约 1µs）。这里改成纯字节追加，
// 直接写进组提交缓冲，全程零分配。
//
// 兼容性约束：输出必须能被 json.Unmarshal 解析回同一个 AOFEntry——
// 重放、复制流、旧文件混排都依赖这一点。字段顺序与 omitempty 语义
// 照抄结构体 tag；字符串走「无需转义则原样拷贝」的快路径，含引号、
// 反斜杠、控制字符或非 ASCII 的罕见值回退到 encoding/json，
// 转义行为与旧实现逐字节相同。

// appendEntryLine 把一条记录（含结尾换行）追加到 dst。
func appendEntryLine(dst []byte, e *AOFEntry) []byte {
	dst = append(dst, `{"type":`...)
	dst = appendJSONString(dst, e.Type)
	dst = append(dst, `,"at_unix_nano":`...)
	dst = strconv.AppendInt(dst, e.AtUnixNano, 10)
	if e.InstanceID != "" {
		dst = append(dst, `,"instance_id":`...)
		dst = appendJSONString(dst, e.InstanceID)
	}
	if e.Password != "" {
		dst = append(dst, `,"password":`...)
		dst = appendJSONString(dst, e.Password)
	}
	if e.MemoryLimitBytes != 0 {
		dst = append(dst, `,"memory_limit_bytes":`...)
		dst = strconv.AppendInt(dst, e.MemoryLimitBytes, 10)
	}
	if e.QPSLimit != 0 {
		dst = append(dst, `,"qps_limit":`...)
		dst = strconv.AppendInt(dst, int64(e.QPSLimit), 10)
	}
	if e.TPSLimit != 0 {
		dst = append(dst, `,"tps_limit":`...)
		dst = strconv.AppendInt(dst, int64(e.TPSLimit), 10)
	}
	if e.StorageMode != "" {
		dst = append(dst, `,"storage_mode":`...)
		dst = appendJSONString(dst, e.StorageMode)
	}
	if e.DB != 0 {
		dst = append(dst, `,"db":`...)
		dst = strconv.AppendInt(dst, int64(e.DB), 10)
	}
	if e.Command != "" {
		dst = append(dst, `,"command":`...)
		dst = appendJSONString(dst, e.Command)
	}
	if len(e.Args) > 0 {
		dst = append(dst, `,"args":[`...)
		for i, a := range e.Args {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, a)
		}
		dst = append(dst, ']')
	}
	return append(dst, '}', '\n')
}

// appendJSONString 追加一个 JSON 字符串字面量。
func appendJSONString(dst []byte, s string) []byte {
	if jsonPlainASCII(s) {
		dst = append(dst, '"')
		dst = append(dst, s...)
		return append(dst, '"')
	}
	// 罕见路径：交给标准库，转义（含 HTML 转义与非法 UTF-8 归一化）
	// 与旧实现完全一致
	b, err := json.Marshal(s)
	if err != nil {
		return append(dst, '"', '"')
	}
	return append(dst, b...)
}

// jsonPlainASCII 报告字符串是否可以不经转义直接嵌入 JSON。
// 保守起见非 ASCII 一律走回退：既避免自行处理 UTF-8 合法性，
// 也保持与 encoding/json 的 HTML 转义行为一致。
func jsonPlainASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' || c >= utf8.RuneSelf {
			return false
		}
	}
	return true
}
