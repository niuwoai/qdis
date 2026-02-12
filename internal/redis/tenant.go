package redis

import (
	"sync"
	"time"
)

// SortedSet 有序集合结构
type SortedSet map[string]float64

// TenantStore 表示一个租户的 Redis 数据存储
type TenantStore struct {
	mu sync.RWMutex

	// 基础 keyspace（参考 miniredis RedisDB）
	keys         map[string]string              // key -> type
	stringKeys   map[string]string              // GET/SET keys
	hashKeys     map[string]map[string]string   // HSET keys
	listKeys     map[string][]string            // LPUSH/RPUSH keys
	setKeys      map[string]map[string]struct{} // SADD keys
	sortedsetKeys map[string]SortedSet         // ZADD keys
	ttl          map[string]time.Time          // TTL (过期时间，绝对时间)

	// 多租户扩展
	InstanceID   string
	Password     string
	usedBytes   int64
	memoryLimit  int64
	qpsLimit    int
	qpsCounter  int
	qpsWindow   time.Time
	tpsLimit    int
	tpsCounter  int
	tpsWindow   time.Time
	CreatedAt   time.Time
	stopCh      chan struct{}                 // 用于停止清理 goroutine
}

// NewTenantStore 创建新的租户存储
func NewTenantStore(instanceID, password string, memoryLimit int64, qpsLimit, tpsLimit int) *TenantStore {
	now := time.Now()
	return &TenantStore{
		keys:          make(map[string]string),
		stringKeys:    make(map[string]string),
		hashKeys:      make(map[string]map[string]string),
		listKeys:      make(map[string][]string),
		setKeys:       make(map[string]map[string]struct{}),
		sortedsetKeys: make(map[string]SortedSet),
		ttl:           make(map[string]time.Time),
		InstanceID:    instanceID,
		Password:      password,
		memoryLimit:   memoryLimit,
		qpsLimit:     qpsLimit,
		qpsWindow:    now,
		tpsLimit:     tpsLimit,
		tpsWindow:    now,
		CreatedAt:    now,
		stopCh:       make(chan struct{}),
	}
}

// CheckPassword 检查密码
func (ts *TenantStore) CheckPassword(pwd string) bool {
	return ts.Password == pwd
}

// GetKeyType 获取 key 的类型
func (ts *TenantStore) GetKeyType(key string) string {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	if typ, ok := ts.keys[key]; ok {
		return typ
	}
	return ""
}

// KeyExists 检查 key 是否存在
func (ts *TenantStore) KeyExists(key string) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	_, ok := ts.keys[key]
	return ok
}

// DeleteKey 删除 key
func (ts *TenantStore) DeleteKey(key string) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	typ, exists := ts.keys[key]
	if !exists {
		return false
	}

	// 计算释放的内存
	var freedBytes int64
	freedBytes += int64(len(key))

	switch typ {
	case "string":
		if val, ok := ts.stringKeys[key]; ok {
			freedBytes += int64(len(val))
			delete(ts.stringKeys, key)
		}
	case "hash":
		if hash, ok := ts.hashKeys[key]; ok {
			for k, v := range hash {
				freedBytes += int64(len(k) + len(v))
			}
			delete(ts.hashKeys, key)
		}
	case "list":
		if list, ok := ts.listKeys[key]; ok {
			for _, v := range list {
				freedBytes += int64(len(v))
			}
			delete(ts.listKeys, key)
		}
	case "set":
		if set, ok := ts.setKeys[key]; ok {
			for k := range set {
				freedBytes += int64(len(k))
			}
			delete(ts.setKeys, key)
		}
	case "zset":
		if zset, ok := ts.sortedsetKeys[key]; ok {
			for k := range zset {
				freedBytes += int64(len(k))
			}
			freedBytes += int64(len(zset) * 8) // float64
			delete(ts.sortedsetKeys, key)
		}
	}

	delete(ts.keys, key)
	delete(ts.ttl, key)
	ts.usedBytes -= freedBytes
	if ts.usedBytes < 0 {
		ts.usedBytes = 0
	}
	return true
}

// isKeyExpired 检查键是否过期
func (ts *TenantStore) isKeyExpired(key string) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	
	if expireTime, ok := ts.ttl[key]; ok {
		return time.Now().After(expireTime)
	}
	return false
}

// checkAndDeleteExpired 检查并删除过期键
func (ts *TenantStore) checkAndDeleteExpired(key string) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	
	if expireTime, ok := ts.ttl[key]; ok {
		if time.Now().After(expireTime) {
			ts.DeleteKey(key)
			return true
		}
	}
	return false
}

// cleanExpiredKeys 清理所有过期键
func (ts *TenantStore) cleanExpiredKeys() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	
	now := time.Now()
	expiredKeys := make([]string, 0)
	
	for key, expireTime := range ts.ttl {
		if now.After(expireTime) {
			expiredKeys = append(expiredKeys, key)
		}
	}
	
	for _, key := range expiredKeys {
		// 使用内部删除，避免重复加锁
		typ, exists := ts.keys[key]
		if !exists {
			continue
		}
		
		var freedBytes int64
		freedBytes += int64(len(key))
		
		switch typ {
		case "string":
			if val, ok := ts.stringKeys[key]; ok {
				freedBytes += int64(len(val))
				delete(ts.stringKeys, key)
			}
		case "hash":
			if hash, ok := ts.hashKeys[key]; ok {
				for k, v := range hash {
					freedBytes += int64(len(k) + len(v))
				}
				delete(ts.hashKeys, key)
			}
		case "list":
			if list, ok := ts.listKeys[key]; ok {
				for _, v := range list {
					freedBytes += int64(len(v))
				}
				delete(ts.listKeys, key)
			}
		case "set":
			if set, ok := ts.setKeys[key]; ok {
				for k := range set {
					freedBytes += int64(len(k))
				}
				delete(ts.setKeys, key)
			}
		case "zset":
			if zset, ok := ts.sortedsetKeys[key]; ok {
				for k := range zset {
					freedBytes += int64(len(k))
				}
				freedBytes += int64(len(zset) * 8)
				delete(ts.sortedsetKeys, key)
			}
		}
		
		delete(ts.keys, key)
		delete(ts.ttl, key)
		ts.usedBytes -= freedBytes
		if ts.usedBytes < 0 {
			ts.usedBytes = 0
		}
	}
}

// StartExpirationCleaner 启动后台清理 goroutine
func (ts *TenantStore) StartExpirationCleaner() {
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
	select {
	case <-ts.stopCh:
		// 已经关闭
	default:
		close(ts.stopCh)
	}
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
	return ts.memoryLimit
}

// GetQPSLimit 获取 QPS 限制
func (ts *TenantStore) GetQPSLimit() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.qpsLimit
}

// GetTPSLimit 获取 TPS 限制
func (ts *TenantStore) GetTPSLimit() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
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

// GetKeyCount 获取 key 数量
func (ts *TenantStore) GetKeyCount() int {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return len(ts.keys)
}

// Flush 清空所有数据
func (ts *TenantStore) Flush() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.keys = make(map[string]string)
	ts.stringKeys = make(map[string]string)
	ts.hashKeys = make(map[string]map[string]string)
	ts.listKeys = make(map[string][]string)
	ts.setKeys = make(map[string]map[string]struct{})
	ts.sortedsetKeys = make(map[string]SortedSet)
	ts.ttl = make(map[string]time.Time)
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

	if _, exists := tm.tenants[instanceID]; !exists {
		return ErrTenantNotFound
	}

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

// GetStringKeys 获取字符串键（用于持久化）
func (ts *TenantStore) GetStringKeys() map[string]string {
	return ts.stringKeys
}

// GetHashKeys 获取哈希键（用于持久化）
func (ts *TenantStore) GetHashKeys() map[string]map[string]string {
	return ts.hashKeys
}

// GetListKeys 获取列表键（用于持久化）
func (ts *TenantStore) GetListKeys() map[string][]string {
	return ts.listKeys
}

// GetSetKeys 获取集合键（用于持久化）
func (ts *TenantStore) GetSetKeys() map[string]map[string]struct{} {
	return ts.setKeys
}

// GetSortedsetKeys 获取有序集合键（用于持久化）
func (ts *TenantStore) GetSortedsetKeys() map[string]SortedSet {
	return ts.sortedsetKeys
}

// GetTTL 获取 TTL（用于持久化）
func (ts *TenantStore) GetTTL() map[string]time.Time {
	return ts.ttl
}

// GetKeys 获取所有键（用于持久化）
func (ts *TenantStore) GetKeys() map[string]string {
	return ts.keys
}

// SetStringKeys 设置字符串键（用于持久化恢复）
func (ts *TenantStore) SetStringKeys(keys map[string]string) {
	ts.stringKeys = keys
}

// SetHashKeys 设置哈希键（用于持久化恢复）
func (ts *TenantStore) SetHashKeys(keys map[string]map[string]string) {
	ts.hashKeys = keys
}

// SetListKeys 设置列表键（用于持久化恢复）
func (ts *TenantStore) SetListKeys(keys map[string][]string) {
	ts.listKeys = keys
}

// SetSetKeys 设置集合键（用于持久化恢复）
func (ts *TenantStore) SetSetKeys(keys map[string]map[string]struct{}) {
	ts.setKeys = keys
}

// SetSortedsetKeys 设置有序集合键（用于持久化恢复）
func (ts *TenantStore) SetSortedsetKeys(keys map[string]SortedSet) {
	ts.sortedsetKeys = keys
}

// SetTTL 设置 TTL（用于持久化恢复）
func (ts *TenantStore) SetTTL(ttl map[string]time.Time) {
	ts.ttl = ttl
}

// SetKeys 设置所有键（用于持久化恢复）
func (ts *TenantStore) SetKeys(keys map[string]string) {
	ts.keys = keys
}
