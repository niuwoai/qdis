package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"qlite-redis/internal/redis"
)

// BindLegacyBaseline 为已停写、已由操作员核对过的旧版完整快照建立首个绑定世代。
// 只接受旧版重写后的空日志，不能从独立文件推断非空增量是否连续。绝不修改输入。
func BindLegacyBaseline(snapshot, journal, output string) (err error) {
	paths := newRewritePaths(snapshot, journal)
	if err := paths.ready(); err != nil {
		return err
	}
	primary, err := os.Stat(snapshot)
	if err != nil {
		return fmt.Errorf("check legacy RDB: %w", err)
	}
	info, err := os.Stat(journal)
	if err != nil {
		return fmt.Errorf("check legacy AOF: %w", err)
	}
	if info.Size() != 0 {
		return errors.New("expected an empty AOF after a quiescent legacy rewrite")
	}
	if err := os.Mkdir(output, 0700); err != nil {
		return fmt.Errorf("create new output directory: %w", err)
	}
	work, err := os.MkdirTemp(output, ".restore-")
	if err != nil {
		return fmt.Errorf("create isolated restore directory: %w", err)
	}
	defer func() { err = errors.Join(err, os.RemoveAll(work)) }()
	manager := redis.NewTenantManagerForPersistence(work)
	defer manager.Close()
	f, err := os.Open(snapshot)
	if err != nil {
		return fmt.Errorf("open legacy snapshot: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	decoded, err := decodeBinaryRDB(bufio.NewReaderSize(f, rdbReaderBufferBytes), primary.Size(), manager, false)
	if err != nil {
		return fmt.Errorf("verify legacy snapshot: %w", err)
	}
	for _, tenant := range decoded.tenants {
		manager.SetTenant(tenant)
	}
	if decoded.version != int(rdbBinaryVersion) || decoded.bound {
		return errors.New("expected an unbound v3 baseline")
	}
	if err := manager.StorageError(); err != nil {
		return fmt.Errorf("restore legacy snapshot: %w", err)
	}
	target := newRewritePaths(filepath.Join(output, "dump.rdb"), filepath.Join(output, "appendonly.aof"))
	if err := NewRDB(target.rdb, 1, manager).PreparePromotion(target.aof); err != nil {
		return fmt.Errorf("create bound baseline: %w", err)
	}
	if err := verifyCommittedPair(target, ""); err != nil {
		return err
	}
	if err := paths.ready(); err != nil {
		return err
	}
	for path, original := range map[string]os.FileInfo{snapshot: primary, journal: info} {
		current, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("recheck legacy input: %w", err)
		}
		if !os.SameFile(original, current) || current.Size() != original.Size() || !current.ModTime().Equal(original.ModTime()) {
			return errors.New("legacy input changed during conversion")
		}
	}
	return nil
}
