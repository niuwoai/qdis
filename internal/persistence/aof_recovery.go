package persistence

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"qlite-redis/internal/logger"
)

// 正常启动已经 Replay 过，打开时只需检查最后一个字节。若调用方单独 Open，
// 同样不能在残尾或未换行的完整记录后直接拼接下一条 JSON。
func openAOFForAppend(path string) (*os.File, int64, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0600)
	if err != nil {
		return nil, 0, err
	}
	st, err := f.Stat()
	if err != nil {
		return nil, 0, errors.Join(err, f.Close())
	}
	if st.Size() > 0 {
		var last [1]byte
		if _, err := f.ReadAt(last[:], st.Size()-1); err != nil {
			return nil, 0, errors.Join(err, f.Close())
		}
		if last[0] != '\n' {
			if err := readAOFRecords(f, nil); err != nil {
				return nil, 0, errors.Join(err, f.Close())
			}
			st, err = f.Stat()
			if err != nil {
				return nil, 0, errors.Join(err, f.Close())
			}
		}
	}
	return f, st.Size(), nil
}

// 逐行读取，不对 JSON 转义或 Base64 编码后的行施加 Scanner 的长度上限。
// offset 只在一行完整通过校验和应用后推进，保留空行和 CRLF 的准确字节数。
func readAOFRecords(f *os.File, apply func(AOFEntry) error) error {
	const readBufferSize = 256 << 10
	r := bufio.NewReaderSize(f, readBufferSize)
	var offset int64
	for line := 1; ; line++ {
		raw, err := r.ReadBytes('\n')
		eof := errors.Is(err, io.EOF)
		if err != nil && !eof {
			return fmt.Errorf("read AOF line %d: %w", line, err)
		}
		if eof && len(raw) == 0 {
			return nil
		}
		if data := bytes.TrimSpace(raw); len(data) > 0 {
			var entry AOFEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				// 只截掉语法上确实未写完的末行。完整但版本未知、参数损坏或
				// 非法的 JSON 必须报错，不能借缺少换行吞掉一条历史记录。
				if eof && incompleteJSON(data) {
					return repairAOFTail(f, offset, raw, true)
				}
				return fmt.Errorf("decode AOF line %d: %w", line, err)
			}
			if entry.Type == aofBaseType {
				if offset != 0 || len(raw) != aofBaseBytes || eof {
					return fmt.Errorf("misplaced or damaged AOF generation record at line %d", line)
				}
			}
			if apply != nil {
				if err := apply(entry); err != nil {
					return fmt.Errorf("apply AOF line %d: %w", line, err)
				}
			}
		}
		if eof {
			return repairAOFTail(f, offset, raw, false)
		}
		offset += int64(len(raw))
	}
}

func incompleteJSON(raw []byte) bool {
	var value json.RawMessage
	return errors.Is(json.NewDecoder(bytes.NewReader(raw)).Decode(&value), io.ErrUnexpectedEOF)
}

// 文件没有残尾时 Replay 只需读权限。修整之前核对当前文件仍是读到的那一代，
// 先把原始残尾和它的目录项持久化，再截断源文件，最后同步新边界。
func repairAOFTail(source *os.File, offset int64, tail []byte, torn bool) (err error) {
	original, err := source.Stat()
	if err != nil {
		return fmt.Errorf("stat AOF before tail repair: %w", err)
	}
	f, err := os.OpenFile(source.Name(), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return fmt.Errorf("open AOF for tail repair: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	var backup string
	if torn {
		backup, err = saveAOFTail(source.Name(), tail)
		if err != nil {
			return fmt.Errorf("save torn AOF tail: %w", err)
		}
	}
	current, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat AOF during tail repair: %w", err)
	}
	if !os.SameFile(original, current) || current.Size() != offset+int64(len(tail)) || !original.ModTime().Equal(current.ModTime()) {
		return errors.New("AOF changed during tail repair")
	}
	if torn {
		if err := f.Truncate(offset); err != nil {
			return fmt.Errorf("truncate torn AOF tail at %d: %w", offset, err)
		}
	} else if _, err := f.WriteString("\n"); err != nil {
		return fmt.Errorf("terminate complete AOF record: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync repaired AOF: %w", err)
	}
	if torn {
		logger.Warn("isolated torn AOF tail", "offset", offset, "bytes", len(tail), "backup", backup)
	}
	return nil
}

func saveAOFTail(path string, tail []byte) (string, error) {
	dir := filepath.Dir(path)
	backup, err := os.CreateTemp(dir, filepath.Base(path)+".torn-*")
	if err != nil {
		return "", err
	}
	if _, err = backup.Write(tail); err == nil {
		err = backup.Sync()
	}
	if err = errors.Join(err, backup.Close()); err != nil {
		return "", err
	}
	if err := syncDir(dir); err != nil {
		return "", err
	}
	return backup.Name(), nil
}
