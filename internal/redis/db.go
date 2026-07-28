package redis

import (
	"time"
)

// NumDBs 每个租户的数据库数量（0-15，兼容 Redis）
const NumDBs = 16

// StreamEntry Stream 条目：ID (timestamp-sequence) -> field-value pairs
type StreamEntry struct {
	ID     string
	Fields map[string]string
}

// Stream 结构：按 ID 有序存储
type Stream struct {
	Entries []StreamEntry
}

// RedisDB 单个逻辑数据库（keyspace）
type RedisDB struct {
	tenant *TenantStore
	index  int // 所属逻辑库编号 0-15

	keys          map[string]string
	stringKeys    map[string]string
	hashKeys      map[string]map[string]string
	listKeys      map[string]*List
	setKeys       map[string]map[string]struct{}
	sortedsetKeys map[string]*SortedSet
	streamKeys    map[string]*Stream
	ttl           map[string]time.Time

	// SCAN 游标索引：order 保存 key 的迭代顺序，游标即其下标；
	// orderPos 是反向索引，让删除保持 O(1)。二者由 setKeyTypeUnsafe /
	// unlinkKeyOrderUnsafe 统一维护，必须与 keys 保持同步。
	order    []string
	orderPos map[string]int

	// lruClock 与 order 平行：下标相同即同一个 key 的最近访问时间。
	// 用切片而非独立的 map，省掉每 key 一个 map 条目的开销，
	// 抽样淘汰时还能按下标 O(1) 随机取样。
	lruClock []uint32
}

// newRedisDB 创建新的逻辑数据库
func newRedisDB(tenant *TenantStore, index int) *RedisDB {
	return &RedisDB{
		tenant:        tenant,
		index:         index,
		keys:          make(map[string]string),
		stringKeys:    make(map[string]string),
		hashKeys:      make(map[string]map[string]string),
		listKeys:      make(map[string]*List),
		setKeys:       make(map[string]map[string]struct{}),
		sortedsetKeys: make(map[string]*SortedSet),
		streamKeys:    make(map[string]*Stream),
		ttl:           make(map[string]time.Time),
		orderPos:      make(map[string]int),
	}
}

// GetKeyType 获取 key 的类型
func (db *RedisDB) GetKeyType(key string) string {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if typ, ok := db.keys[key]; ok {
		return typ
	}
	return ""
}

// KeyExists 检查 key 是否存在
func (db *RedisDB) KeyExists(key string) bool {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	_, ok := db.keys[key]
	return ok
}

// DeleteKey 删除 key
func (db *RedisDB) DeleteKey(key string) bool {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	return db.deleteKeyUnsafe(key)
}

// IsKeyExpired 检查键是否过期
func (db *RedisDB) IsKeyExpired(key string) bool {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	if expireTime, ok := db.ttl[key]; ok {
		return time.Now().After(expireTime)
	}
	return false
}

// CheckAndDeleteExpired 检查并删除过期键（调用方需未持锁，内部会加锁）
func (db *RedisDB) CheckAndDeleteExpired(key string) bool {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	if db.isKeyExpiredUnsafe(key, time.Now()) {
		db.deleteKeyUnsafe(key)
		return true
	}
	return false
}

// isKeyExpiredUnsafe 检查键是否过期，调用方必须已持有 tenant 锁。
func (db *RedisDB) isKeyExpiredUnsafe(key string, now time.Time) bool {
	expireTime, ok := db.ttl[key]
	return ok && now.After(expireTime)
}

// estimateKeyMemoryUnsafe 估算一个已存在 key 的内存占用，调用方必须已持有 tenant 锁。
func (db *RedisDB) estimateKeyMemoryUnsafe(key string) int64 {
	typ, exists := db.keys[key]
	if !exists {
		return 0
	}
	switch typ {
	case TypeString:
		if val, ok := db.stringKeys[key]; ok {
			return db.tenant.EstimateMemory(key, val)
		}
	case TypeHash:
		if hash, ok := db.hashKeys[key]; ok {
			return db.tenant.EstimateMemory(key, hash)
		}
	case TypeList:
		if list, ok := db.listKeys[key]; ok {
			return db.tenant.EstimateMemory(key, list)
		}
	case TypeSet:
		if set, ok := db.setKeys[key]; ok {
			return db.tenant.EstimateMemory(key, set)
		}
	case TypeZSet:
		if zset, ok := db.sortedsetKeys[key]; ok {
			return db.tenant.EstimateMemory(key, zset)
		}
	case TypeStream:
		if stream, ok := db.streamKeys[key]; ok {
			var size int64
			size += int64(len(key)) + 64
			for _, e := range stream.Entries {
				size += int64(len(e.ID))
				for k, v := range e.Fields {
					size += int64(len(k) + len(v))
				}
			}
			return size
		}
	}
	return int64(len(key)) + 64
}

// deleteKeyUnsafe 删除 key，调用方必须已持有 tenant 写锁
func (db *RedisDB) deleteKeyUnsafe(key string) bool {
	typ, exists := db.keys[key]
	if !exists {
		return false
	}
	freedBytes := db.estimateKeyMemoryUnsafe(key)
	switch typ {
	case TypeString:
		delete(db.stringKeys, key)
	case TypeHash:
		delete(db.hashKeys, key)
	case TypeList:
		delete(db.listKeys, key)
	case TypeSet:
		delete(db.setKeys, key)
	case TypeZSet:
		delete(db.sortedsetKeys, key)
	case TypeStream:
		delete(db.streamKeys, key)
	}
	delete(db.keys, key)
	delete(db.ttl, key)
	db.unlinkKeyOrderUnsafe(key)
	db.tenant.usedBytes -= freedBytes
	if db.tenant.usedBytes < 0 {
		db.tenant.usedBytes = 0
	}
	return true
}

// GetKeyCount 获取当前 db 的 key 数量
func (db *RedisDB) GetKeyCount() int {
	db.tenant.mu.RLock()
	defer db.tenant.mu.RUnlock()
	return len(db.keys)
}

// cleanExpiredKeysUnsafe 清理当前 db 的过期键，调用方需未持锁
func (db *RedisDB) cleanExpiredKeysUnsafe() {
	db.tenant.mu.Lock()
	defer db.tenant.mu.Unlock()
	now := time.Now()
	for key, expireTime := range db.ttl {
		if now.After(expireTime) {
			db.deleteKeyUnsafe(key)
		}
	}
}

// 持久化用 Accessors（调用方需持有 tenant 锁）
func (db *RedisDB) GetKeys() map[string]string                 { return db.keys }
func (db *RedisDB) GetStringKeys() map[string]string           { return db.stringKeys }
func (db *RedisDB) GetHashKeys() map[string]map[string]string  { return db.hashKeys }
func (db *RedisDB) GetListKeys() map[string]*List              { return db.listKeys }
func (db *RedisDB) GetSetKeys() map[string]map[string]struct{} { return db.setKeys }
func (db *RedisDB) GetSortedsetKeys() map[string]*SortedSet    { return db.sortedsetKeys }
func (db *RedisDB) GetStreamKeys() map[string]*Stream          { return db.streamKeys }
func (db *RedisDB) GetTTL() map[string]time.Time               { return db.ttl }

// SetKeys 覆盖整个 keyspace 并重建 SCAN 迭代索引（持久化恢复用）。
func (db *RedisDB) SetKeys(keys map[string]string) {
	db.keys = keys
	db.rebuildKeyOrderUnsafe()
}

func (db *RedisDB) SetStringKeys(m map[string]string)           { db.stringKeys = m }
func (db *RedisDB) SetHashKeys(m map[string]map[string]string)  { db.hashKeys = m }
func (db *RedisDB) SetListKeys(m map[string]*List)              { db.listKeys = m }
func (db *RedisDB) SetSetKeys(m map[string]map[string]struct{}) { db.setKeys = m }
func (db *RedisDB) SetSortedsetKeys(m map[string]*SortedSet)    { db.sortedsetKeys = m }
func (db *RedisDB) SetStreamKeys(m map[string]*Stream)          { db.streamKeys = m }
func (db *RedisDB) SetTTL(m map[string]time.Time)               { db.ttl = m }
