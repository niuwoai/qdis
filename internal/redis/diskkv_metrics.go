package redis

// DiskKVBasePath 返回构造 manager 时确定的 Pebble 根目录，包括尚无磁盘租户的情形。
func (m *TenantManager) DiskKVBasePath() string { return m.diskKVBase }

// PebbleBlockCacheBytes 汇总当前已发布租户各自独立的块缓存实际占用。
// 不在 manager 或租户锁内调用 Pebble，也不因采集而打开数据库。
func (m *TenantManager) PebbleBlockCacheBytes() int64 {
	var total int64
	if index := m.tenantIndex.Load(); index != nil {
		for _, tenant := range *index {
			tenant.mu.RLock()
			store := tenant.diskKV
			tenant.mu.RUnlock()
			if store != nil {
				total += store.blockCacheBytes()
			}
		}
	}
	return total
}

func (s *tenantDiskKV) blockCacheBytes() int64 {
	s.lifecycle.RLock()
	defer s.lifecycle.RUnlock()
	if db := s.db.Load(); db != nil {
		return db.Metrics().BlockCache.Size
	}
	return 0
}
