package persistence

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// 不允许把日志本身当作临时快照（或反过来），也不能把目录、符号链接当作
// 可以轮换的普通文件。尤其提升时，旧 AOF 可能从未打开过。
func (p rewritePaths) validate() error {
	seen := make(map[string]bool)
	var files []os.FileInfo
	for _, path := range []string{p.rdb, p.aof, p.manifest, p.manifest + ".tmp", p.oldRDB, p.oldAOF,
		p.newRDB, p.newRDB + ".tmp", backupPath(p.newRDB), p.newAOF, backupPath(p.rdb)} {
		if path == "" {
			return errors.New("empty persistence path")
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		if seen[abs] {
			return fmt.Errorf("overlapping persistence paths: %s", path)
		}
		seen[abs] = true
		stat, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !stat.Mode().IsRegular() {
			return fmt.Errorf("not a regular persistence file: %s", path)
		}
		for _, other := range files {
			if os.SameFile(other, stat) {
				return fmt.Errorf("persistence paths reference the same file: %s", path)
			}
		}
		files = append(files, stat)
	}
	return nil
}

func (p rewritePaths) ready() error {
	if err := p.validate(); err != nil {
		return err
	}
	for _, path := range []string{p.manifest, p.oldRDB, p.oldAOF} {
		if exists, err := pathExists(path); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("unfinished AOF rewrite requires recovery: %s", path)
		}
	}
	return nil
}

// installRewritePair 是重写和提升唯一的文件切换入口。所有新文件必须先写完并
// fsync；prepared 持久化后才能更名，两个目录都持久化后才能写 committed。
func installRewritePair(paths rewritePaths, generation string, promotion bool) error {
	hadRDB, err := pathExists(paths.rdb)
	if err != nil {
		return err
	}
	hadAOF, err := pathExists(paths.aof)
	if err != nil {
		return err
	}
	if !hadAOF && !promotion {
		return errors.New("source AOF disappeared during rewrite")
	}
	if err := syncRewriteDirs(paths); err != nil {
		return fmt.Errorf("sync staged AOF pair: %w", err)
	}
	manifest := rewriteManifest{
		Version: boundRewriteManifestVersion, Phase: "prepared", Generation: generation,
		HadRDB: hadRDB, HadAOF: hadAOF, RDBPath: paths.rdb, AOFPath: paths.aof,
	}
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		return fmt.Errorf("prepare AOF pair: %w", err)
	}
	if err := swapRewriteFiles(paths, manifest); err != nil {
		return errors.Join(err, rollbackRewrite(paths, manifest))
	}
	manifest.Phase = "committed"
	if err := writeRewriteManifest(paths.manifest, manifest); err != nil {
		// committed 可能已更名成功，只是目录 fsync 失败；先重新持久化 prepared，
		// 避免回滚到一半又崩溃时，重启按 committed 清理唯一可用的旧文件。
		manifest.Phase = "prepared"
		if resetErr := writeRewriteManifest(paths.manifest, manifest); resetErr != nil {
			return errors.Join(fmt.Errorf("commit AOF pair: %w", err), fmt.Errorf("cannot restore prepared marker: %w", resetErr))
		}
		return errors.Join(fmt.Errorf("commit AOF pair: %w", err), rollbackRewrite(paths, manifest))
	}
	return nil
}

func swapRewriteFiles(p rewritePaths, m rewriteManifest) error {
	if m.HadRDB {
		if err := os.Rename(p.rdb, p.oldRDB); err != nil {
			return fmt.Errorf("stage old RDB: %w", err)
		}
	}
	if err := os.Rename(p.newRDB, p.rdb); err != nil {
		return fmt.Errorf("install rewritten RDB: %w", err)
	}
	if m.HadAOF {
		if err := os.Rename(p.aof, p.oldAOF); err != nil {
			return fmt.Errorf("stage old AOF: %w", err)
		}
	}
	if err := os.Rename(p.newAOF, p.aof); err != nil {
		return fmt.Errorf("install rewritten AOF: %w", err)
	}
	return syncRewriteDirs(p)
}

// 恢复时逆序撤销更名。直到撤销操作及清单删除都持久化后再清理暂存文件，
// 因此即使回滚本身被打断，也能区分「尚未替换」与「旧文件不见了」。
func rollbackRewrite(paths rewritePaths, m rewriteManifest) error {
	strict := m.Version == boundRewriteManifestVersion
	if err := rollbackComponent(paths.aof, paths.oldAOF, paths.newAOF, m.HadAOF, strict); err != nil {
		return fmt.Errorf("rollback AOF: %w", err)
	}
	if err := rollbackComponent(paths.rdb, paths.oldRDB, paths.newRDB, m.HadRDB, strict); err != nil {
		return fmt.Errorf("rollback RDB: %w", err)
	}
	if err := clearRewriteManifest(paths); err != nil {
		return err
	}
	return removeRewriteStaging(paths)
}

func rollbackComponent(current, old, stage string, hadFile, strict bool) error {
	saved, err := pathExists(old)
	if err != nil {
		return err
	}
	staged, err := pathExists(stage)
	if err != nil {
		return err
	}
	exists, err := pathExists(current)
	if err != nil {
		return err
	}
	if hadFile && !saved {
		if !exists || (strict && !staged) {
			return fmt.Errorf("missing original file %s", old)
		}
		return nil
	}
	if saved && !hadFile || staged && exists {
		return fmt.Errorf("ambiguous prepared files for %s", current)
	}
	if exists {
		if err := os.Rename(current, stage); err != nil {
			return err
		}
	}
	if saved {
		return os.Rename(old, current)
	}
	return nil
}

func clearRewriteManifest(p rewritePaths) error {
	if err := syncRewriteDirs(p); err != nil {
		return err
	}
	if err := removeIfExists(p.manifest); err != nil {
		return err
	}
	return syncDir(filepath.Dir(p.manifest))
}
