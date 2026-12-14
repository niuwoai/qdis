package redis

import "context"

// SampleTenants 仅读取不可变索引和计数器。忙碌的租户不应阻塞数据请求或被当作零用量。
func (tm *TenantManager) SampleTenants(ctx context.Context) (used, qps, evicted *int64) {
	index := tm.tenantIndex.Load()
	if index == nil {
		return nil, nil, nil
	}
	var bytes, calls, removed int64
	complete, counted := true, true
	for _, t := range *index {
		if ctx.Err() != nil {
			return nil, nil, nil
		}
		if t.mu.TryRLock() {
			bytes += t.usedBytes
			t.mu.RUnlock()
		} else {
			complete = false
		}
		if t.GetQPSLimit() <= 0 {
			// 不限流租户没有维护当前窗口计数。
			counted = false
		}
		calls += int64(t.GetCurrentQPS())
		removed += t.EvictedKeys()
	}
	if complete {
		used = &bytes
	}
	if counted {
		qps = &calls
	}
	return used, qps, &removed
}
