package redis

import (
	"crypto/rand"
	"os"
	"path/filepath"
)

// NewReplicaSnapshot 在独立的磁盘目录重建快照，避免校验失败时污染在线租户。
// 目录仍由磁盘租户首次写入时创建，纯内存副本不依赖磁盘 KV 路径。
func (tm *TenantManager) NewReplicaSnapshot() (*TenantManager, func() error) {
	dir := filepath.Join(tm.diskKVBase, ".replica-"+rand.Text())
	return NewTenantManagerForPersistence(dir), func() error { return os.RemoveAll(dir) }
}

// InstallReplicaSnapshot 接收已完成校验和追赶的私有快照。调用时复制线程是唯一写入者，
// 读请求通过原子索引一次看见整个新租户表。旧表移到临时管理器，供调用方关闭。
func (tm *TenantManager) InstallReplicaSnapshot(snapshot *TenantManager) {
	tm.mu.Lock()
	tm.tenants, snapshot.tenants = snapshot.tenants, tm.tenants
	tm.publishTenantIndexUnsafe()
	snapshot.publishTenantIndexUnsafe()
	tm.mu.Unlock()
}
