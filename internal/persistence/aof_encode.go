package persistence

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"
)

// 旧日志没有版本号，参数均为 JSON 字符串。第二版遇到非 UTF-8 字节时整组
// 参数改用独立的 args_b64 字段，避免与合法文本（包括看似 Base64 的键）混淆。
const aofEntryVersion = 2

// MarshalJSON 与在线追加走同一条编码路径，避免复制或转存时丢失二进制参数。
func (e AOFEntry) MarshalJSON() ([]byte, error) {
	return appendEntryJSON(nil, &e), nil
}

// UnmarshalJSON 统一处理重放、重写和复制流。解码失败时不发布半条记录。
func (e *AOFEntry) UnmarshalJSON(raw []byte) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8 in AOF JSON")
	}
	type fields AOFEntry
	var record struct {
		fields
		Version    int       `json:"version"`
		BinaryArgs []*string `json:"args_b64"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if record.Version != 0 && record.Version != aofEntryVersion {
		return fmt.Errorf("unsupported AOF entry version %d", record.Version)
	}
	if record.BinaryArgs != nil {
		if record.Version != aofEntryVersion || record.Args != nil {
			return errors.New("invalid AOF argument encoding")
		}
		record.Args = make([]string, len(record.BinaryArgs))
		for i, arg := range record.BinaryArgs {
			if arg == nil {
				return fmt.Errorf("null AOF binary argument %d", i)
			}
			b, err := base64.StdEncoding.Strict().DecodeString(*arg)
			if err != nil {
				return fmt.Errorf("decode AOF binary argument %d: %w", i, err)
			}
			record.Args[i] = string(b)
		}
	}
	*e = AOFEntry(record.fields)
	return nil
}

func appendEntryLine(dst []byte, e *AOFEntry) []byte {
	return append(appendEntryJSON(dst, e), '\n')
}

// 直接追加到组提交缓冲，纯 ASCII 的常见路径不需要中间分配。
func appendEntryJSON(dst []byte, e *AOFEntry) []byte {
	dst = append(dst, `{"version":`...)
	dst = strconv.AppendInt(dst, aofEntryVersion, 10)
	dst = append(dst, `,"type":`...)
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
	if e.MaxmemoryPolicy != "" {
		dst = append(dst, `,"maxmemory_policy":`...)
		dst = appendJSONString(dst, e.MaxmemoryPolicy)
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
		binaryArgs := false
		for _, arg := range e.Args {
			if !utf8.ValidString(arg) {
				binaryArgs = true
				break
			}
		}
		if binaryArgs {
			dst = append(dst, `,"args_b64":[`...)
		} else {
			dst = append(dst, `,"args":[`...)
		}
		for i, arg := range e.Args {
			if i > 0 {
				dst = append(dst, ',')
			}
			if binaryArgs {
				dst = append(dst, '"')
				dst = base64.StdEncoding.AppendEncode(dst, []byte(arg))
				dst = append(dst, '"')
			} else {
				dst = appendJSONString(dst, arg)
			}
		}
		dst = append(dst, ']')
	}
	return append(dst, '}')
}

// appendJSONString 追加一个 JSON 字符串字面量。
func appendJSONString(dst []byte, s string) []byte {
	if jsonPlainASCII(s) {
		dst = append(dst, '"')
		dst = append(dst, s...)
		return append(dst, '"')
	}
	// 二进制参数已走 Base64 分支，这里只需处理普通文本的 JSON 转义。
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
