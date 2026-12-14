package redis

import "github.com/cockroachdb/pebble/v2"

// 所有选中的磁盘键共享一次提交和相同的故障状态，成功后再更新内存索引。
func (ts *TenantStore) evictDiskStringsUnsafe(victims []evictedKey) bool {
	for i, victim := range victims {
		if ts.dbs[victim.db].entries[victim.key].valueType() != TypeString {
			continue
		}
		return ts.diskKV.batch(func(batch *pebble.Batch) error {
			for _, v := range victims[i:] {
				if ts.dbs[v.db].entries[v.key].valueType() == TypeString {
					if err := batch.Delete(diskStringKey(v.db, v.key), nil); err != nil {
						return err
					}
				}
			}
			return nil
		}) == nil
	}
	return true
}
