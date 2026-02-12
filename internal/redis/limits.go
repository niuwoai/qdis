package redis

import (
	"time"
)

// CheckQPS 检查 QPS 限制
func (ts *TenantStore) CheckQPS() error {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	now := time.Now()
	// 如果窗口已过期，重置计数器
	if now.Sub(ts.qpsWindow) >= time.Second {
		ts.qpsCounter = 0
		ts.qpsWindow = now
	}

	ts.qpsCounter++
	if ts.qpsCounter > ts.qpsLimit {
		return ErrRateLimit
	}

	return nil
}

// CheckMemory 检查内存限制（写操作前调用）
func (ts *TenantStore) CheckMemory(delta int64) error {
	ts.mu.RLock()
	defer ts.mu.RUnlock()

	if ts.usedBytes+delta > ts.memoryLimit {
		return ErrMemoryLimit
	}

	return nil
}

