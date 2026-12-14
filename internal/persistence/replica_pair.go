package persistence

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
)

// ReplicaPair 在临时副本里校验主库快照和续传的日志段。只有整段校验完成，
// 复制线程才可发布临时管理器。断线后从最后一条完整记录处继续累积摘要。
type ReplicaPair struct {
	generation string
	base       aofBase
	digest     hash.Hash
	remaining  int64
}

// LoadReplicaBaseline 与本地 AOF 恢复一样保留历史 TTL，不允许读取旧备份。
func (r *RDB) LoadReplicaBaseline() (*ReplicaPair, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, err := os.Open(r.path)
	if err != nil {
		return nil, fmt.Errorf("open replica snapshot: %w", err)
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat replica snapshot: %w", err)
	}
	sum := sha256.New()
	reader := bufio.NewReaderSize(io.TeeReader(f, sum), rdbReaderBufferBytes)
	decoded, err := decodeBinaryRDB(reader, stat.Size(), r.manager, true)
	if err != nil {
		return nil, fmt.Errorf("decode replica snapshot: %w", err)
	}
	r.installSnapshot(decoded)
	return &ReplicaPair{generation: hex.EncodeToString(sum.Sum(nil))}, nil
}

// Accept 仅接受第一个完整元数据行和紧随其后的连续记录。返回值标识元数据行。
func (p *ReplicaPair) Accept(line []byte, end int64) (bool, error) {
	header := p.digest == nil
	if header {
		if len(line) != aofBaseBytes || json.Unmarshal(line, &p.base) != nil || p.base.Type != aofBaseType ||
			p.base.Generation != p.generation || p.base.Start < 0 || p.base.TailBytes < 0 || p.base.TailBytes > end-aofBaseBytes {
			return false, errors.New("replica snapshot and AOF generation mismatch")
		}
		canonical, err := p.base.line()
		if err != nil || !bytes.Equal(canonical, line) {
			return false, errors.New("invalid replica generation header")
		}
		p.digest, p.remaining = p.base.checksum(), p.base.TailBytes
	} else if p.remaining > 0 {
		p.remaining -= int64(len(line))
		if p.remaining < 0 {
			return false, errors.New("replica tail ends inside a record")
		}
		p.digest.Write(line)
	} else {
		return false, nil
	}
	if p.remaining == 0 && hex.EncodeToString(p.digest.Sum(nil)) != p.base.Checksum {
		return false, errors.New("replica AOF tail checksum mismatch")
	}
	return header, nil
}
