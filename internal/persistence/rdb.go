package persistence

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"qlite-redis/internal/logger"
	"qlite-redis/internal/redis"
)

// RDB RDB 持久化管理器
type RDB struct {
	path     string
	interval time.Duration
	manager  *redis.TenantManager
	mu       sync.Mutex
	ticker   *time.Ticker
	stopCh   chan struct{}
	stopOnce sync.Once // 确保 stopCh 只关闭一次
}

// NewRDB 创建 RDB 管理器
func NewRDB(path string, intervalMinutes int, manager *redis.TenantManager) *RDB {
	if intervalMinutes <= 0 {
		intervalMinutes = 5
	}
	return &RDB{
		path:     path,
		interval: time.Duration(intervalMinutes) * time.Minute,
		manager:  manager,
		stopCh:   make(chan struct{}),
	}
}

// Start 启动定时快照
func (r *RDB) Start() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 防止重复启动 goroutine
	if r.ticker != nil {
		return
	}

	ticker := time.NewTicker(r.interval)
	r.ticker = ticker
	go func() {
		for {
			select {
			case <-ticker.C:
				if err := r.Dump(); err != nil {
					logger.Error("error dumping RDB", "error", err, "path", r.path)
				}
			case <-r.stopCh:
				return
			}
		}
	}()
}

// Stop 停止定时快照
func (r *RDB) Stop() {
	r.mu.Lock()
	if r.ticker != nil {
		r.ticker.Stop()
		r.ticker = nil
	}
	r.mu.Unlock()

	r.stopOnce.Do(func() {
		close(r.stopCh)
		// 最后保存一次
		if err := r.Dump(); err != nil {
			logger.Error("error dumping RDB on stop", "error", err, "path", r.path)
		} else {
			logger.Info("RDB dumped successfully", "path", r.path)
		}
	})
}

// tenantSnapshot 租户快照数据（不包含锁）
type tenantSnapshot struct {
	instanceID string
	data       TenantData
}

// collectTenantData 收集单个租户的数据（持有锁的时间最短）
func (r *RDB) collectTenantData(instanceID string) *tenantSnapshot {
	tenant, err := r.manager.GetTenant(instanceID)
	if err != nil {
		return nil
	}

	tenant.RLock()
	defer tenant.RUnlock()

	snapshot := &tenantSnapshot{
		instanceID: instanceID,
		data: TenantData{
			Password:         tenant.Password,
			MemoryLimitBytes: tenant.MemoryLimitUnsafe(),
			QPSLimit:         tenant.QPSLimitUnsafe(),
			TPSLimit:         tenant.TPSLimitUnsafe(),
			Databases:        make(map[int]DBData),
		},
	}

	// 遍历 16 个 db 保存
	for dbIdx := 0; dbIdx < redis.NumDBs; dbIdx++ {
		db := tenant.GetDBForPersistence(dbIdx)
		dbData := DBData{
			StringKeys:    make(map[string]string),
			HashKeys:      make(map[string]map[string]string),
			ListKeys:      make(map[string][]string),
			SetKeys:       make(map[string][]string),
			SortedsetKeys: make(map[string]map[string]float64),
			StreamKeys:    make(map[string][]StreamEntryData),
			TTL:           make(map[string]int64),
		}

		for k, v := range db.GetStringKeys() {
			dbData.StringKeys[k] = v
		}
		for k, v := range db.GetHashKeys() {
			dbData.HashKeys[k] = make(map[string]string)
			for fk, fv := range v {
				dbData.HashKeys[k][fk] = fv
			}
		}
		for k, v := range db.GetListKeys() {
			dbData.ListKeys[k] = make([]string, len(v))
			copy(dbData.ListKeys[k], v)
		}
		for k, v := range db.GetSetKeys() {
			members := make([]string, 0, len(v))
			for member := range v {
				members = append(members, member)
			}
			dbData.SetKeys[k] = members
		}
		for k, v := range db.GetSortedsetKeys() {
			dbData.SortedsetKeys[k] = make(map[string]float64)
			for member, score := range v {
				dbData.SortedsetKeys[k][member] = score
			}
		}
		for k, stream := range db.GetStreamKeys() {
			entries := make([]StreamEntryData, 0, len(stream.Entries))
			for _, e := range stream.Entries {
				entries = append(entries, StreamEntryData{ID: e.ID, Fields: e.Fields})
			}
			dbData.StreamKeys[k] = entries
		}
		now := time.Now()
		for k, expireTime := range db.GetTTL() {
			if now.Before(expireTime) {
				remaining := expireTime.Sub(now)
				dbData.TTL[k] = int64(remaining.Seconds())
			}
		}

		// 仅保存非空 db
		if len(dbData.StringKeys) > 0 || len(dbData.HashKeys) > 0 || len(dbData.ListKeys) > 0 ||
			len(dbData.SetKeys) > 0 || len(dbData.SortedsetKeys) > 0 || len(dbData.StreamKeys) > 0 {
			snapshot.data.Databases[dbIdx] = dbData
		}
	}

	return snapshot
}

// Dump 保存快照
func (r *RDB) Dump() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	format := RDBFormat{
		Version:  1,
		DumpedAt: time.Now(),
		Tenants:  make(map[string]TenantData),
	}

	// 获取所有租户 ID
	tenantIDs := r.manager.ListTenants()

	// 收集所有租户数据（每个租户锁的持有时间最短）
	for _, instanceID := range tenantIDs {
		snapshot := r.collectTenantData(instanceID)
		if snapshot != nil {
			format.Tenants[snapshot.instanceID] = snapshot.data
		}
	}

	// 写入文件
	data, err := json.MarshalIndent(format, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal RDB: %w", err)
	}

	// 先写入临时文件，然后重命名（原子操作）
	tmpPath := r.path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		// 清理临时文件
		os.Remove(tmpPath)
		return fmt.Errorf("failed to write RDB: %w", err)
	}

	if err := os.Rename(tmpPath, r.path); err != nil {
		// 清理临时文件
		os.Remove(tmpPath)
		return fmt.Errorf("failed to rename RDB: %w", err)
	}

	return nil
}

// Load 加载快照
func (r *RDB) Load() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	data, err := os.ReadFile(r.path)
	if err != nil {
		if os.IsNotExist(err) {
			// 文件不存在，正常情况
			return nil
		}
		return fmt.Errorf("failed to read RDB: %w", err)
	}

	var format RDBFormat
	if err := json.Unmarshal(data, &format); err != nil {
		return fmt.Errorf("failed to unmarshal RDB: %w", err)
	}

	// 恢复租户数据
	for instanceID, tenantData := range format.Tenants {
		memoryLimit := tenantData.MemoryLimitBytes
		if memoryLimit <= 0 {
			memoryLimit = 67108864
		}
		qpsLimit := tenantData.QPSLimit
		if qpsLimit <= 0 {
			qpsLimit = 500
		}
		tpsLimit := tenantData.TPSLimit
		if tpsLimit <= 0 {
			tpsLimit = 100
		}
		password := tenantData.Password

		tenant := redis.NewTenantStore(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
		tenant.Lock()

		now := time.Now()
		var totalBytes int64

		// 新格式：使用 Databases
		if len(tenantData.Databases) > 0 {
			for dbIdx, dbData := range tenantData.Databases {
				if dbIdx < 0 || dbIdx >= redis.NumDBs {
					continue
				}
				db := tenant.GetDBForPersistence(dbIdx)
				keys := make(map[string]string)
				stringKeys := make(map[string]string)
				hashKeys := make(map[string]map[string]string)
				listKeys := make(map[string][]string)
				setKeys := make(map[string]map[string]struct{})
				sortedsetKeys := make(map[string]redis.SortedSet)
				streamKeys := make(map[string]*redis.Stream)
				ttl := make(map[string]time.Time)

				for k, v := range dbData.StringKeys {
					keys[k] = "string"
					stringKeys[k] = v
				}
				for k, v := range dbData.HashKeys {
					keys[k] = "hash"
					hashKeys[k] = v
				}
				for k, v := range dbData.ListKeys {
					keys[k] = "list"
					listKeys[k] = v
				}
				for k, members := range dbData.SetKeys {
					keys[k] = "set"
					set := make(map[string]struct{})
					for _, member := range members {
						set[member] = struct{}{}
					}
					setKeys[k] = set
				}
				for k, v := range dbData.SortedsetKeys {
					keys[k] = "zset"
					zset := make(redis.SortedSet)
					for member, score := range v {
						zset[member] = score
					}
					sortedsetKeys[k] = zset
				}
				for k, entries := range dbData.StreamKeys {
					keys[k] = "stream"
					stream := &redis.Stream{Entries: make([]redis.StreamEntry, 0, len(entries))}
					for _, e := range entries {
						stream.Entries = append(stream.Entries, redis.StreamEntry{ID: e.ID, Fields: e.Fields})
					}
					streamKeys[k] = stream
				}
				for k, seconds := range dbData.TTL {
					if seconds > 0 {
						ttl[k] = now.Add(time.Duration(seconds) * time.Second)
					}
				}

				db.SetKeys(keys)
				db.SetStringKeys(stringKeys)
				db.SetHashKeys(hashKeys)
				db.SetListKeys(listKeys)
				db.SetSetKeys(setKeys)
				db.SetSortedsetKeys(sortedsetKeys)
				db.SetStreamKeys(streamKeys)
				db.SetTTL(ttl)

				for k, v := range stringKeys {
					totalBytes += tenant.EstimateMemory(k, v)
				}
				for k, v := range hashKeys {
					totalBytes += tenant.EstimateMemory(k, v)
				}
				for k, v := range listKeys {
					totalBytes += tenant.EstimateMemory(k, v)
				}
				for k, v := range setKeys {
					totalBytes += tenant.EstimateMemory(k, v)
				}
				for k, v := range sortedsetKeys {
					totalBytes += tenant.EstimateMemory(k, v)
				}
				for k, stream := range streamKeys {
					totalBytes += int64(len(k))
					for _, e := range stream.Entries {
						totalBytes += int64(len(e.ID))
						for fk, fv := range e.Fields {
							totalBytes += int64(len(fk) + len(fv))
						}
					}
				}
			}
		} else {
			// 兼容旧格式：无 Databases 时，数据在 db0
			db := tenant.GetDBForPersistence(0)
			keys := make(map[string]string)
			stringKeys := make(map[string]string)
			hashKeys := make(map[string]map[string]string)
			listKeys := make(map[string][]string)
			setKeys := make(map[string]map[string]struct{})
			sortedsetKeys := make(map[string]redis.SortedSet)
			ttl := make(map[string]time.Time)

			for k, v := range tenantData.StringKeys {
				keys[k] = "string"
				stringKeys[k] = v
			}
			for k, v := range tenantData.HashKeys {
				keys[k] = "hash"
				hashKeys[k] = v
			}
			for k, v := range tenantData.ListKeys {
				keys[k] = "list"
				listKeys[k] = v
			}
			for k, members := range tenantData.SetKeys {
				keys[k] = "set"
				set := make(map[string]struct{})
				for _, member := range members {
					set[member] = struct{}{}
				}
				setKeys[k] = set
			}
			for k, v := range tenantData.SortedsetKeys {
				keys[k] = "zset"
				zset := make(redis.SortedSet)
				for member, score := range v {
					zset[member] = score
				}
				sortedsetKeys[k] = zset
			}
			for k, seconds := range tenantData.TTL {
				if seconds > 0 {
					ttl[k] = now.Add(time.Duration(seconds) * time.Second)
				}
			}

			db.SetKeys(keys)
			db.SetStringKeys(stringKeys)
			db.SetHashKeys(hashKeys)
			db.SetListKeys(listKeys)
			db.SetSetKeys(setKeys)
			db.SetSortedsetKeys(sortedsetKeys)
			db.SetTTL(ttl)

			for k, v := range stringKeys {
				totalBytes += tenant.EstimateMemory(k, v)
			}
			for k, v := range hashKeys {
				totalBytes += tenant.EstimateMemory(k, v)
			}
			for k, v := range listKeys {
				totalBytes += tenant.EstimateMemory(k, v)
			}
			for k, v := range setKeys {
				totalBytes += tenant.EstimateMemory(k, v)
			}
			for k, v := range sortedsetKeys {
				totalBytes += tenant.EstimateMemory(k, v)
			}
		}

		tenant.SetUsedBytesUnsafe(totalBytes)
		tenant.Unlock()
		r.manager.SetTenant(tenant)
	}

	if len(format.Tenants) > 0 {
		logger.Info("RDB loaded", "tenant_count", len(format.Tenants), "path", r.path)
	}
	return nil
}
