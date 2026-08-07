package persistence

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

const rewriteManifestVersion = 1

const (
	// rewriteTailCatchUpTargetBytes 把最终写锁内需要复制的数据约束在一个小窗口。
	// 真正的上限是复制这段期间新产生的数据；若磁盘追不上写入，则本次 rewrite
	// 安全失败，不用一次长时间全局停顿换取强行提交。
	rewriteTailCatchUpTargetBytes int64 = 8 << 20
	rewriteTailCatchUpMaxPasses         = 8
)

type rewriteManifest struct {
	Version int    `json:"version"`
	Phase   string `json:"phase"`
	HadRDB  bool   `json:"had_rdb"`
	RDBPath string `json:"rdb_path"`
	AOFPath string `json:"aof_path"`
}

type rewritePaths struct {
	rdb      string
	aof      string
	newRDB   string
	newAOF   string
	oldRDB   string
	oldAOF   string
	manifest string
}

func newRewritePaths(rdbPath, aofPath string) rewritePaths {
	return rewritePaths{
		rdb:      rdbPath,
		aof:      aofPath,
		newRDB:   rdbPath + ".aof-rewrite.new",
		newAOF:   aofPath + ".rewrite.new",
		oldRDB:   rdbPath + ".aof-rewrite.old",
		oldAOF:   aofPath + ".rewrite.old",
		manifest: aofPath + ".rewrite-manifest",
	}
}

// RecoverAOFRewrite 在加载 RDB/AOF 之前恢复一次被进程崩溃打断的双文件切换。
// prepared 表示新旧文件尚未完成提交，统一回滚；committed 表示新文件已成对
// 安装，统一前滚清理。这样不会出现“新 RDB + 旧 AOF”导致重复回放，或
// “旧 RDB + 尾部 AOF”导致数据缺失。
func RecoverAOFRewrite(aofPath, rdbPath string) error {
	paths := newRewritePaths(rdbPath, aofPath)
	raw, err := os.ReadFile(paths.manifest)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read aof rewrite manifest: %w", err)
	}
	var manifest rewriteManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return fmt.Errorf("decode aof rewrite manifest: %w", err)
	}
	if manifest.Version != rewriteManifestVersion || manifest.RDBPath != rdbPath || manifest.AOFPath != aofPath {
		return fmt.Errorf("invalid aof rewrite manifest")
	}
	switch manifest.Phase {
	case "prepared":
		return rollbackRewrite(paths, manifest.HadRDB)
	case "committed":
		return finishCommittedRewrite(paths)
	default:
		return fmt.Errorf("invalid aof rewrite phase %q", manifest.Phase)
	}
}

// Rewrite 把边界前的历史在隔离 manager 中折叠为 RDB，同时让在线写继续追加。
// 只有“固化边界”和“切换文件”两个短窗口持有 seqMu；GB 级 AOF 的回放、
// keyspace 重建、RDB 编码与落盘均不阻塞数据命令。
func (a *AOF) Rewrite(rdb *RDB) error {
	if rdb == nil {
		return errors.New("rdb is required for aof rewrite")
	}
	// 手动触发（控制 API）与自动触发可能并发：后到者直接返回，控制面映射
	// 为 409，不排队重复执行。
	if !a.rewriteRunning.CompareAndSwap(false, true) {
		return ErrRewriteInProgress
	}
	defer a.rewriteRunning.Store(false)
	// rewriteMu 仅用于 Close 等待在途 rewrite 收尾；互斥由上面的 CAS 保证。
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()
	if exists, err := pathExists(newRewritePaths(rdb.Path(), a.path).manifest); err != nil {
		return err
	} else if exists {
		return errors.New("unfinished aof rewrite transaction requires recovery before retry")
	}

	rewriteStartedAt := time.Now()
	defer func() {
		a.writeMu.Lock()
		a.lastRewriteDuration = time.Since(rewriteStartedAt)
		a.writeMu.Unlock()
	}()
	boundary, err := a.captureRewriteBoundary()
	if err != nil {
		return err
	}
	if a.rewriteBoundaryHook != nil {
		a.rewriteBoundaryHook()
	}

	paths := newRewritePaths(rdb.Path(), a.path)
	if err := removeRewriteStaging(paths); err != nil {
		return err
	}
	if err := a.foldPrefixToRDB(rdb, paths.newRDB, boundary); err != nil {
		cleanupRewriteStaging(paths, a.path)
		return err
	}
	newFile, copiedThrough, tailSize, err := a.prepareRewriteTail(paths, boundary)
	if err != nil {
		cleanupRewriteStaging(paths, a.path)
		return err
	}
	if err := a.commitRewrite(paths, copiedThrough, tailSize, newFile); err != nil {
		return err
	}
	if err := finishCommittedRewrite(paths); err != nil {
		logger.Warn("aof rewrite committed but cleanup failed", "error", err, "path", a.path)
	}
	return nil
}

func cleanupRewriteStaging(paths rewritePaths, aofPath string) {
	if err := removeRewriteStaging(paths); err != nil {
		logger.Warn("failed to clean aof rewrite staging files", "error", err, "path", aofPath)
	}
}

func (a *AOF) captureRewriteBoundary() (int64, error) {
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file == nil {
		return 0, errors.New("aof is not open")
	}
	if err := a.flushLocked(); err != nil {
		return 0, fmt.Errorf("flush aof rewrite boundary: %w", err)
	}
	// 中间边界只供同一文件上的固定区间读取，不需要在全局顺序锁内 fsync。
	// 最终提交会同时同步源 AOF 与新 AOF，崩溃发生在提交前时仍使用旧文件对。
	return a.written, nil
}

func (a *AOF) foldPrefixToRDB(rdb *RDB, stagePath string, boundary int64) error {
	diskBase, err := os.MkdirTemp(filepath.Dir(a.path), ".qdis-aof-fold-disk-")
	if err != nil {
		return fmt.Errorf("create isolated rewrite storage: %w", err)
	}
	foldManager := redis.NewTenantManagerForPersistence(diskBase)
	defer func() {
		foldManager.Close()
		if err := os.RemoveAll(diskBase); err != nil {
			logger.Warn("failed to remove aof rewrite storage", "error", err, "path", diskBase)
		}
	}()

	if err := NewRDB(rdb.Path(), 1, foldManager).Load(); err != nil {
		return fmt.Errorf("load aof rewrite baseline: %w", err)
	}
	a.writeMu.Lock()
	replayBatch, replayPause := a.rewriteReplayBatch, a.rewriteReplayPause
	a.writeMu.Unlock()
	if err := replayAOFPrefix(a.path, boundary, foldManager, replayBatch, replayPause); err != nil {
		return fmt.Errorf("fold aof rewrite prefix: %w", err)
	}
	if err := NewRDB(stagePath, 1, foldManager).Dump(); err != nil {
		return fmt.Errorf("write staged rewrite snapshot: %w", err)
	}
	return nil
}

func replayAOFPrefix(path string, size int64, manager *redis.TenantManager, replayBatch int, replayPause time.Duration) error {
	if size == 0 {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(io.NewSectionReader(file, 0, size))
	scanner.Buffer(make([]byte, 0, 1024*1024), 32*1024*1024)
	line := 0
	for scanner.Scan() {
		line++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		var entry AOFEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if err := ApplyEntry(manager, entry); err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if replayBatch > 0 && replayPause > 0 && line%replayBatch == 0 {
			time.Sleep(replayPause)
		}
	}
	return scanner.Err()
}

// prepareRewriteTail 在不持有 seqMu 的情况下把边界后的 AOF 追入暂存文件。
// 当写入速度持续高于磁盘复制速度、在有限轮次内无法把差距收敛到目标窗口时，
// 本次 rewrite 返回错误并保留旧文件对，避免在最终提交时长时间阻塞所有写命令。
func (a *AOF) prepareRewriteTail(paths rewritePaths, boundary int64) (*os.File, int64, int64, error) {
	if err := removeIfExists(paths.newAOF); err != nil {
		return nil, 0, 0, err
	}
	destination, err := os.OpenFile(paths.newAOF, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, 0, 0, err
	}
	failed := true
	defer func() {
		if failed {
			_ = destination.Close()
		}
	}()

	copiedThrough := boundary
	var tailSize int64
	for pass := 0; pass < rewriteTailCatchUpMaxPasses; pass++ {
		end, err := a.captureRewriteBoundary()
		if err != nil {
			return nil, 0, 0, err
		}
		chunkSize := end - copiedThrough
		if chunkSize < 0 {
			return nil, 0, 0, fmt.Errorf("aof rewrite tail moved backwards from %d to %d", copiedThrough, end)
		}
		if chunkSize == 0 {
			break
		}
		if a.rewriteTailCopyHook != nil {
			a.rewriteTailCopyHook(copiedThrough, end)
		}
		if err := copyAOFRange(destination, paths.aof, copiedThrough, end); err != nil {
			return nil, 0, 0, err
		}
		if err := destination.Sync(); err != nil {
			return nil, 0, 0, fmt.Errorf("sync staged aof rewrite tail: %w", err)
		}
		copiedThrough = end
		tailSize += chunkSize
		if chunkSize <= rewriteTailCatchUpTargetBytes {
			break
		}
	}

	// 最后一轮只做观测：若复制速度赶不上在线追加，宁可稍后重试，也不把一个
	// 大尾巴带进全局写锁。小于目标的差距再在锁外追一次，进一步缩短提交窗口。
	end, err := a.captureRewriteBoundary()
	if err != nil {
		return nil, 0, 0, err
	}
	remaining := end - copiedThrough
	if remaining < 0 {
		return nil, 0, 0, fmt.Errorf("aof rewrite tail moved backwards from %d to %d", copiedThrough, end)
	}
	if remaining > rewriteTailCatchUpTargetBytes {
		return nil, 0, 0, fmt.Errorf("aof rewrite tail cannot catch up: %d bytes remain after %d passes", remaining, rewriteTailCatchUpMaxPasses)
	}
	if remaining > 0 {
		if a.rewriteTailCopyHook != nil {
			a.rewriteTailCopyHook(copiedThrough, end)
		}
		if err := copyAOFRange(destination, paths.aof, copiedThrough, end); err != nil {
			return nil, 0, 0, err
		}
		if err := destination.Sync(); err != nil {
			return nil, 0, 0, fmt.Errorf("sync staged aof rewrite tail: %w", err)
		}
		copiedThrough = end
		tailSize += remaining
	}

	failed = false
	return destination, copiedThrough, tailSize, nil
}

func (a *AOF) commitRewrite(paths rewritePaths, copiedThrough, tailSize int64, newFile *os.File) error {
	committed := false
	defer func() {
		if !committed {
			_ = newFile.Close()
		}
	}()
	a.seqMu.Lock()
	defer a.seqMu.Unlock()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.file == nil {
		return errors.New("aof is not open")
	}
	if err := a.flushLocked(); err != nil {
		return fmt.Errorf("flush aof rewrite tail: %w", err)
	}
	if err := a.syncLocked(); err != nil {
		return fmt.Errorf("sync aof rewrite tail: %w", err)
	}
	if copiedThrough > a.written {
		return fmt.Errorf("aof rewrite tail boundary %d exceeds current size %d", copiedThrough, a.written)
	}

	finalTailSize := a.written - copiedThrough
	if err := copyAOFRange(newFile, paths.aof, copiedThrough, a.written); err != nil {
		return err
	}
	tailSize += finalTailSize
	if err := newFile.Sync(); err != nil {
		return fmt.Errorf("sync final aof rewrite tail: %w", err)
	}
	hadRDB, err := pathExists(paths.rdb)
	if err != nil {
		return err
	}
	manifest := rewriteManifest{Version: rewriteManifestVersion, Phase: "prepared", HadRDB: hadRDB, RDBPath: paths.rdb, AOFPath: paths.aof}
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		return err
	}
	if err := swapRewriteFiles(paths, hadRDB); err != nil {
		_ = rollbackRewrite(paths, hadRDB)
		return err
	}
	manifest.Phase = "committed"
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		_ = rollbackRewrite(paths, hadRDB)
		return err
	}

	oldFile := a.file
	a.file = newFile
	a.pending = a.pending[:0]
	a.epoch++
	a.written = tailSize
	a.lastRewriteSize = a.baselineSize()
	a.lastRewriteAt = time.Now()
	close(a.notify)
	a.notify = make(chan struct{})
	committed = true
	if err := oldFile.Close(); err != nil {
		logger.Warn("failed to close old aof after rewrite", "error", err, "path", paths.oldAOF)
	}
	return nil
}

func copyAOFRange(destination *os.File, sourcePath string, start, end int64) error {
	if end < start {
		return fmt.Errorf("invalid aof copy range %d..%d", start, end)
	}
	source, err := os.Open(sourcePath)
	if err != nil {
		return err
	}
	defer source.Close()
	size := end - start
	if size == 0 {
		return nil
	}
	if _, err := io.CopyN(destination, io.NewSectionReader(source, start, size), size); err != nil {
		return fmt.Errorf("copy aof rewrite range %d..%d: %w", start, end, err)
	}
	return nil
}

func swapRewriteFiles(paths rewritePaths, hadRDB bool) error {
	if hadRDB {
		if err := os.Rename(paths.rdb, paths.oldRDB); err != nil {
			return fmt.Errorf("stage old RDB: %w", err)
		}
	}
	if err := os.Rename(paths.newRDB, paths.rdb); err != nil {
		return fmt.Errorf("install rewritten RDB: %w", err)
	}
	if err := os.Rename(paths.aof, paths.oldAOF); err != nil {
		return fmt.Errorf("stage old AOF: %w", err)
	}
	if err := os.Rename(paths.newAOF, paths.aof); err != nil {
		return fmt.Errorf("install rewritten AOF: %w", err)
	}
	return syncRewriteDirs(paths)
}

func rollbackRewrite(paths rewritePaths, hadRDB bool) error {
	if exists, _ := pathExists(paths.oldAOF); exists {
		if err := removeIfExists(paths.aof); err != nil {
			return err
		}
		if err := os.Rename(paths.oldAOF, paths.aof); err != nil {
			return err
		}
	}
	if exists, _ := pathExists(paths.oldRDB); exists {
		if err := removeIfExists(paths.rdb); err != nil {
			return err
		}
		if err := os.Rename(paths.oldRDB, paths.rdb); err != nil {
			return err
		}
	} else if !hadRDB {
		if staged, _ := pathExists(paths.newRDB); !staged {
			if err := removeIfExists(paths.rdb); err != nil {
				return err
			}
		}
	}
	if err := removeRewriteStaging(paths); err != nil {
		return err
	}
	if err := removeIfExists(paths.manifest); err != nil {
		return err
	}
	return syncRewriteDirs(paths)
}

func finishCommittedRewrite(paths rewritePaths) error {
	if exists, _ := pathExists(paths.oldRDB); exists {
		if err := removeIfExists(backupPath(paths.rdb)); err != nil {
			return err
		}
		if err := os.Rename(paths.oldRDB, backupPath(paths.rdb)); err != nil {
			return err
		}
	}
	if err := removeIfExists(paths.oldAOF); err != nil {
		return err
	}
	if err := removeRewriteStaging(paths); err != nil {
		return err
	}
	if err := removeIfExists(paths.manifest); err != nil {
		return err
	}
	return syncRewriteDirs(paths)
}

func removeRewriteStaging(paths rewritePaths) error {
	for _, path := range []string{paths.newRDB, backupPath(paths.newRDB), paths.newAOF} {
		if err := removeIfExists(path); err != nil {
			return err
		}
	}
	return nil
}

func writeRewriteManifest(path string, manifest rewriteManifest) error {
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := writeAndSyncFile(tmp, raw, 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func removeIfExists(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func pathExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func syncRewriteDirs(paths rewritePaths) error {
	if err := syncDir(filepath.Dir(paths.rdb)); err != nil {
		return err
	}
	if filepath.Dir(paths.aof) != filepath.Dir(paths.rdb) {
		return syncDir(filepath.Dir(paths.aof))
	}
	return nil
}
