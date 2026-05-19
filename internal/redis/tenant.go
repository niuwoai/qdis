package redis

import (
	"crypto/subtle"
	"sync"
	"time"
)

// SortedSet 有序集合结构
type SortedSet map[string]float64

// TenantStore 表示一个租户的 Redis 数据存储（含 16 个逻辑数据库 0-15）
type TenantStore struct {
	mu sync.RWMutex

	dbs [NumDBs]*RedisDB // 16 个逻辑数据库

	// 多租户扩展
	InstanceID     string
	Password       string
	usedBytes      int64
	memoryLimit    int64
	qpsLimit       int
	qpsCounter     int
	qpsWindow      time.Time
	tpsLimit       int
	tpsCounter     int
	tpsWindow      time.Time
	CreatedAt      time.Time
	stopCh         chan struct{}
	stopOnce       sync.Once  // 确保 stopCh 只关闭一次
	cleanerStarted bool       // 标记清理 goroutine 是否已启动
	cleanerMu      sync.Mutex // 保护 cleanerStarted
}

// NewTenantStore 创建新的租户存储
func NewTenantStore(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) *TenantStore {
	now := time.Now()
	ts := &TenantStore{
		InstanceID:  instanceID,
		Password:    password,
		memoryLimit: memoryLimit,
		qpsLimit:    qpsLimit,
		qpsWindow:   now,
		tpsLimit:    tpsLimit,
		tpsWindow:   now,
		CreatedAt:   now,
		stopCh:      make(chan struct{}),
	}
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i] = newRedisDB(ts)
	}
	return ts
}

// GetDB 获取指定索引的数据库（0-15）
func (ts *TenantStore) GetDB(index int) *RedisDB {
	if index < 0 || index >= NumDBs {
		return ts.dbs[0]
	}
	return ts.dbs[index]
}

// CheckPassword 检查密码
func (ts *TenantStore) CheckPassword(pwd string) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	if len(ts.Password) != len(pwd) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(ts.Password), []byte(pwd)) == 1
}

// cleanExpiredKeys 清理所有 16 个数据库的过期键
func (ts *TenantStore) cleanExpiredKeys() {
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i].cleanExpiredKeysUnsafe()
	}
}

// StartExpirationCleaner 启动后台清理 goroutine
func (ts *TenantStore) StartExpirationCleaner() {
	ts.cleanerMu.Lock()
	defer ts.cleanerMu.Unlock()

	// 防止重复启动 goroutine
	if ts.cleanerStarted {
		return
	}

	ts.cleanerStarted = true
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ts.cleanExpiredKeys()
			case <-ts.stopCh:
				return
			}
		}
	}()
}

// StopExpirationCleaner 停止后台清理 goroutine
func (ts *TenantStore) StopExpirationCleaner() {
	ts.stopOnce.Do(func() {
		close(ts.stopCh)
	})
}

// EstimateMemory 估算内存使用（key + value + 固定开销）
func (ts *TenantStore) EstimateMemory(key string, value interface{}) int64 {
	var size int64
	size += int64(len(key))
	size += 64 // 固定开销

	switch v := value.(type) {
	case string:
		size += int64(len(v))
	case map[string]string:
		for k, val := range v {
			size += int64(len(k) + len(val))
		}
	case []string:
		for _, s := range v {
			size += int64(len(s))
		}
	case map[string]struct{}:
		for k := range v {
			size += int64(len(k))
		}
	case SortedSet:
		for k := range v {
			size += int64(len(k))
		}
		size += int64(len(v) * 8) // float64
	}

	return size
}

// AddMemory 增加内存使用
func (ts *TenantStore) AddMemory(bytes int64) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.usedBytes += bytes
}

// SetUsedBytesUnsafe 设置已使用内存，调用方必须已持有写锁（用于持久化恢复）
func (ts *TenantStore) SetUsedBytesUnsafe(bytes int64) {
	ts.usedBytes = bytes
}

// SubMemory 减少内存使用
func (ts *TenantStore) SubMemory(bytes int64) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.usedBytes -= bytes
	if ts.usedBytes < 0 {
		ts.usedBytes = 0
	}
}

// GetUsedBytes 获取已使用内存
func (ts *TenantStore) GetUsedBytes() int64 {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.usedBytes
}

// GetMemoryLimit 获取内存限制
func (ts *TenantStore) GetMemoryLimit() int64 {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.MemoryLimitUnsafe()
}

// GetQPSLimit 获取 QPS 限制
func (ts *TenantStore) GetQPSLimit() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.QPSLimitUnsafe()
}

// GetTPSLimit 获取 TPS 限制
func (ts *TenantStore) GetTPSLimit() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.TPSLimitUnsafe()
}

// MemoryLimitUnsafe 返回内存限制，调用方必须已持有 tenant 锁。
func (ts *TenantStore) MemoryLimitUnsafe() int64 {
	return ts.memoryLimit
}

// QPSLimitUnsafe 返回 QPS 限制，调用方必须已持有 tenant 锁。
func (ts *TenantStore) QPSLimitUnsafe() int {
	return ts.qpsLimit
}

// TPSLimitUnsafe 返回 TPS 限制，调用方必须已持有 tenant 锁。
func (ts *TenantStore) TPSLimitUnsafe() int {
	return ts.tpsLimit
}

// SetMemoryLimit 设置内存限制
func (ts *TenantStore) SetMemoryLimit(limit int64) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.memoryLimit = limit
}

// SetQPSLimit 设置 QPS 限制
func (ts *TenantStore) SetQPSLimit(limit int) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.qpsLimit = limit
}

// SetTPSLimit 设置 TPS 限制
func (ts *TenantStore) SetTPSLimit(limit int) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.tpsLimit = limit
}

// SetPassword 设置密码
func (ts *TenantStore) SetPassword(pwd string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.Password = pwd
}

// GetKeyCount 获取租户总 key 数量（所有 16 个 db 之和）
func (ts *TenantStore) GetKeyCount() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	n := 0
	for i := 0; i < NumDBs; i++ {
		n += len(ts.dbs[i].keys)
	}
	return n
}

// Flush 清空所有 16 个数据库
func (ts *TenantStore) Flush() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	for i := 0; i < NumDBs; i++ {
		ts.dbs[i] = newRedisDB(ts)
	}
	ts.usedBytes = 0
}

// TenantManager 管理所有租户
type TenantManager struct {
	mu      sync.RWMutex
	tenants map[string]*TenantStore
}

// NewTenantManager 创建租户管理器
func NewTenantManager() *TenantManager {
	return &TenantManager{
		tenants: make(map[string]*TenantStore),
	}
}

// CreateTenant 创建租户
func (tm *TenantManager) CreateTenant(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if _, exists := tm.tenants[instanceID]; exists {
		return ErrTenantExists
	}

	tenant := NewTenantStore(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
	tenant.StartExpirationCleaner()
	tm.tenants[instanceID] = tenant
	return nil
}

// GetTenant 获取租户
func (tm *TenantManager) GetTenant(instanceID string) (*TenantStore, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	tenant, exists := tm.tenants[instanceID]
	if !exists {
		return nil, ErrTenantNotFound
	}
	return tenant, nil
}

// DeleteTenant 删除租户
func (tm *TenantManager) DeleteTenant(instanceID string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tenant, exists := tm.tenants[instanceID]
	if !exists {
		return ErrTenantNotFound
	}

	// 停止后台清理 goroutine，避免泄漏
	tenant.StopExpirationCleaner()
	delete(tm.tenants, instanceID)
	return nil
}

// ListTenants 列出所有租户 ID
func (tm *TenantManager) ListTenants() []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	ids := make([]string, 0, len(tm.tenants))
	for id := range tm.tenants {
		ids = append(ids, id)
	}
	return ids
}

// GetTenantCount 获取租户数量
func (tm *TenantManager) GetTenantCount() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return len(tm.tenants)
}

// GetTotalUsedBytes 获取所有租户的已用内存总和
func (tm *TenantManager) GetTotalUsedBytes() int64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var total int64
	for _, t := range tm.tenants {
		total += t.GetUsedBytes()
	}
	return total
}

// GetTotalQPS 获取所有租户的当前 QPS 总和
func (tm *TenantManager) GetTotalQPS() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var total int
	for _, t := range tm.tenants {
		total += t.GetCurrentQPS()
	}
	return total
}

// SetTenant 设置租户（用于持久化恢复）
func (tm *TenantManager) SetTenant(tenant *TenantStore) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tenant.StartExpirationCleaner()
	tm.tenants[tenant.InstanceID] = tenant
}

// Lock 锁定租户（用于持久化）
func (ts *TenantStore) Lock() {
	ts.mu.Lock()
}

// Unlock 解锁租户（用于持久化）
func (ts *TenantStore) Unlock() {
	ts.mu.Unlock()
}

// RLock 读锁定租户（用于持久化）
func (ts *TenantStore) RLock() {
	ts.mu.RLock()
}

// RUnlock 读解锁租户（用于持久化）
func (ts *TenantStore) RUnlock() {
	ts.mu.RUnlock()
}

// GetDBForPersistence 获取指定 db 用于持久化（0-15）
func (ts *TenantStore) GetDBForPersistence(index int) *RedisDB {
	if index < 0 || index >= NumDBs {
		return ts.dbs[0]
	}
	return ts.dbs[index]
}
