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
	"path/filepath"
	"time"

	"qlite-redis/internal/logger"
)

const (
	aofBaseType = "aof_base_v1"
	// 首行定长，便于在锁外流式追赶日志，提交时只回填一行元数据。
	aofBaseBytes = 320
)

// aofBase 是 NDJSON 文件首行，不是业务命令。generation 是带随机世代标记的
// 完整 RDB 的 SHA-256；start 是被折叠的源日志偏移。tail_bytes 覆盖在提交
// 窗口内继承的连续尾部，后续正常追加的记录仍由 AOF 回放逐行校验。
type aofBase struct {
	Type       string `json:"type"`
	Generation string `json:"generation"`
	Start      int64  `json:"start"`
	TailBytes  int64  `json:"tail_bytes"`
	Checksum   string `json:"sha256"`
}

func (base aofBase) checksum() hash.Hash {
	h := sha256.New()
	fmt.Fprintf(h, "%s:%s:%d:", base.Type, base.Generation, base.Start)
	return h
}

func (base aofBase) line() ([]byte, error) {
	raw, err := json.Marshal(base)
	if err != nil {
		return nil, err
	}
	if len(raw) >= aofBaseBytes {
		return nil, errors.New("AOF base record exceeds reserved space")
	}
	line := bytes.Repeat([]byte{' '}, aofBaseBytes)
	copy(line, raw)
	line[len(line)-1] = '\n'
	return line, nil
}

// 写入主句柄仍使用 O_APPEND，单独打开暂存文件回填首行，不改变追加位点。
func (base aofBase) seal(path string) error {
	line, err := base.line()
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open staged AOF for sealing: %w", err)
	}
	_, writeErr := f.WriteAt(line, 0)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return fmt.Errorf("write AOF generation record: %w", err)
	}
	return nil
}

// stageAOFBase 只在隔离折叠实例或已经停止复制和外部写入的提升实例中调用。
// 对编码流计算摘要，避免在提交锁内重新读取大快照。
func (r *RDB) stageAOFBase(paths rewritePaths, offset int64) (aofBase, error) {
	digest := sha256.New()
	err := writeAtomicWithBackupFunc(paths.newRDB, func(w io.Writer) error {
		return r.writeSnapshot(io.MultiWriter(w, digest))
	})
	if err != nil {
		return aofBase{}, fmt.Errorf("write staged snapshot: %w", err)
	}
	return aofBase{Type: aofBaseType, Generation: hex.EncodeToString(digest.Sum(nil)), Start: offset}, nil
}

// LoadForAOF 校验基线并保留历史 TTL。调用方必须先 RecoverAOFRewrite，在
// 无过期回收器的 manager 上装载，再 Replay、Open；任一步失败均不得就绪。
// 绝不读 .bak：旧快照缺少折叠进本世代的前缀，无法与新尾部组合。
func (r *RDB) LoadForAOF(aofPath string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	paths := newRewritePaths(r.path, aofPath)
	if err := paths.ready(); err != nil {
		return err
	}
	exists, err := pathExists(r.path)
	if err != nil {
		return err
	}
	if !exists {
		if backup, err := pathExists(backupPath(r.path)); err != nil {
			return err
		} else if backup {
			return errors.New("missing primary RDB: cannot pair a backup from another generation with the AOF")
		}
		return checkStandaloneAOF(aofPath)
	}
	file, err := os.Open(r.path)
	if err != nil {
		return fmt.Errorf("open required RDB: %w", err)
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat required RDB: %w", err)
	}
	// 校验和解码必须读取同一个文件描述符，不能重新按路径打开已验证的快照。
	if err := verifyPair(paths.aof, io.NewSectionReader(file, 0, stat.Size()), ""); err != nil {
		return fmt.Errorf("cannot verify RDB/AOF generation (refusing backup fallback): %w", err)
	}
	decoded, err := decodeBinaryRDB(bufio.NewReaderSize(file, rdbReaderBufferBytes), stat.Size(), r.manager, true)
	if err != nil {
		return fmt.Errorf("load AOF baseline: %w", err)
	}
	r.installSnapshot(decoded)
	return nil
}

// 没有任何 RDB 的首次启动或独立历史日志是唯一无需绑定的情况。若日志已是
// 增量段，不能当作空库全量日志；残缺的首条业务记录交给宿主回放流程处理。
func checkStandaloneAOF(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if len(bytes.TrimSpace(line)) == 0 {
			if errors.Is(err, io.EOF) {
				return nil
			}
			continue
		}
		var first AOFEntry
		if decodeErr := json.Unmarshal(line, &first); decodeErr != nil {
			if errors.Is(err, io.EOF) && !bytes.Contains(line, []byte(aofBaseType)) {
				return nil
			}
			return fmt.Errorf("invalid standalone AOF start: %w", decodeErr)
		}
		if first.Type != "tenant_create" {
			return errors.New("missing primary RDB: AOF is not a standalone tenant history")
		}
		return nil
	}
}

func verifyCommittedPair(paths rewritePaths, expected string) error {
	file, err := os.Open(paths.rdb)
	if err != nil {
		return fmt.Errorf("open committed RDB: %w", err)
	}
	defer file.Close()
	return verifyPair(paths.aof, file, expected)
}

func verifyPair(aofPath string, snapshotFile io.Reader, expected string) error {
	log, err := os.Open(aofPath)
	if err != nil {
		return fmt.Errorf("open required AOF: %w", err)
	}
	defer log.Close()
	var line [aofBaseBytes]byte
	if _, err := io.ReadFull(log, line[:]); err != nil {
		return fmt.Errorf("missing or incomplete AOF generation record: %w", err)
	}
	var base aofBase
	if err := json.Unmarshal(line[:], &base); err != nil || base.Type != aofBaseType || base.Start < 0 || base.TailBytes < 0 {
		return errors.New("invalid or unbound AOF generation record")
	}
	canonical, err := base.line()
	if err != nil || !bytes.Equal(line[:], canonical) {
		return errors.New("damaged AOF generation record")
	}
	if expected != "" && expected != base.Generation {
		return errors.New("AOF generation differs from committed manifest")
	}
	digest := base.checksum()
	if _, err := io.CopyN(digest, log, base.TailBytes); err != nil {
		return fmt.Errorf("missing bytes in committed AOF segment starting at %d: %w", base.Start, err)
	}
	if hex.EncodeToString(digest.Sum(nil)) != base.Checksum {
		return errors.New("AOF segment checksum mismatch")
	}
	snapshot := sha256.New()
	if _, err := io.Copy(snapshot, snapshotFile); err != nil {
		return fmt.Errorf("read RDB generation: %w", err)
	}
	if hex.EncodeToString(snapshot.Sum(nil)) != base.Generation {
		return errors.New("RDB checksum or AOF generation mismatch: missing continuous history")
	}
	return nil
}

// PreparePromotion 在保持只读且复制已停止时，用本机当前状态创建快照和零条
// 业务记录的新日志。调用方成功后直接 Open，不得回放提升前的旧 AOF。
func (r *RDB) PreparePromotion(aofPath string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	paths := newRewritePaths(r.path, aofPath)
	if err := paths.ready(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(aofPath), 0755); err != nil {
		return fmt.Errorf("create promotion AOF directory: %w", err)
	}
	if err := removeRewriteStaging(paths); err != nil {
		return err
	}
	staged := NewRDB(paths.newRDB, 1, r.manager)
	staged.snapshotAt = time.Now().UnixNano()
	base, err := staged.stageAOFBase(paths, 0)
	if err != nil {
		return err
	}
	base.Checksum = hex.EncodeToString(base.checksum().Sum(nil))
	line, err := base.line()
	if err != nil {
		return err
	}
	if err := writeAndSyncFile(paths.newAOF, line, 0600); err != nil {
		cleanupRewriteStaging(paths, aofPath)
		return fmt.Errorf("write promotion AOF: %w", err)
	}
	if err := installRewritePair(paths, base.Generation, true); err != nil {
		return fmt.Errorf("install promotion pair: %w", err)
	}
	if err := finishCommittedRewrite(paths); err != nil {
		logger.Warn("promotion committed but cleanup failed", "error", err, "path", aofPath)
	}
	return nil
}
