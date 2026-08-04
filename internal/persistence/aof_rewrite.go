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
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()
	ownsRunningFlag := a.rewriteRunning.CompareAndSwap(false, true)
	if ownsRunningFlag {
		defer a.rewriteRunning.Store(false)
	}
	if exists, err := pathExists(newRewritePaths(rdb.Path(), a.path).manifest); err != nil {
		return err
	} else if exists {
		return errors.New("unfinished aof rewrite transaction requires recovery before retry")
	}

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
		return err
	}
	if err := a.commitRewrite(paths, boundary); err != nil {
		return err
	}
	if err := finishCommittedRewrite(paths); err != nil {
		logger.Warn("aof rewrite committed but cleanup failed", "error", err, "path", a.path)
	}
	return nil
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
	if err := a.syncLocked(); err != nil {
		return 0, fmt.Errorf("sync aof rewrite boundary: %w", err)
	}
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
	if err := replayAOFPrefix(a.path, boundary, foldManager); err != nil {
		return fmt.Errorf("fold aof rewrite prefix: %w", err)
	}
	if err := NewRDB(stagePath, 1, foldManager).Dump(); err != nil {
		return fmt.Errorf("write staged rewrite snapshot: %w", err)
	}
	return nil
}

func replayAOFPrefix(path string, size int64, manager *redis.TenantManager) error {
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
	}
	return scanner.Err()
}

func (a *AOF) commitRewrite(paths rewritePaths, boundary int64) error {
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
	if boundary > a.written {
		return fmt.Errorf("aof rewrite boundary %d exceeds current size %d", boundary, a.written)
	}

	newFile, tailSize, err := stageAOFTail(paths, boundary, a.written)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = newFile.Close()
		}
	}()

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

func stageAOFTail(paths rewritePaths, start, end int64) (*os.File, int64, error) {
	if err := removeIfExists(paths.newAOF); err != nil {
		return nil, 0, err
	}
	source, err := os.Open(paths.aof)
	if err != nil {
		return nil, 0, err
	}
	defer source.Close()
	destination, err := os.OpenFile(paths.newAOF, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, 0, err
	}
	tailSize := end - start
	if _, err := io.CopyN(destination, io.NewSectionReader(source, start, tailSize), tailSize); err != nil {
		destination.Close()
		return nil, 0, fmt.Errorf("copy aof rewrite tail: %w", err)
	}
	if err := destination.Sync(); err != nil {
		destination.Close()
		return nil, 0, fmt.Errorf("sync aof rewrite tail: %w", err)
	}
	return destination, tailSize, nil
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
