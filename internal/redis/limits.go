package redis

import (
	"time"
)

// CheckQPS 检查 QPS 限制（总命令数/秒）
func (ts *TenantStore) CheckQPS() error {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	now := time.Now()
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

// CheckTPS 检查 TPS 限制（写命令数/秒）
func (ts *TenantStore) CheckTPS() error {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	now := time.Now()
	if now.Sub(ts.tpsWindow) >= time.Second {
		ts.tpsCounter = 0
		ts.tpsWindow = now
	}

	ts.tpsCounter++
	if ts.tpsCounter > ts.tpsLimit {
		return ErrTPSLimit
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

