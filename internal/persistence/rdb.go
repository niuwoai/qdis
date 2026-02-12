package persistence

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"qlite-redis/internal/redis"
)

// RDB RDB 持久化管理器
type RDB struct {
	path      string
	interval  time.Duration
	manager   *redis.TenantManager
	mu        sync.Mutex
	ticker    *time.Ticker
	stopCh    chan struct{}
}

// NewRDB 创建 RDB 管理器
func NewRDB(path string, intervalMinutes int, manager *redis.TenantManager) *RDB {
	return &RDB{
		path:     path,
		interval: time.Duration(intervalMinutes) * time.Minute,
		manager:  manager,
		stopCh:   make(chan struct{}),
	}
}

// Start 启动定时快照
func (r *RDB) Start() {
	r.ticker = time.NewTicker(r.interval)
	go func() {
		for {
			select {
			case <-r.ticker.C:
				if err := r.Dump(); err != nil {
					fmt.Printf("Error dumping RDB: %v\n", err)
				}
			case <-r.stopCh:
				return
			}
		}
	}()
}

// Stop 停止定时快照
func (r *RDB) Stop() {
	if r.ticker != nil {
		r.ticker.Stop()
	}
	close(r.stopCh)
	// 最后保存一次
	r.Dump()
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

	for _, instanceID := range tenantIDs {
		tenant, err := r.manager.GetTenant(instanceID)
		if err != nil {
			continue
		}

		tenant.RLock()
		data := TenantData{
			StringKeys:    make(map[string]string),
			HashKeys:      make(map[string]map[string]string),
			ListKeys:      make(map[string][]string),
			SetKeys:       make(map[string][]string),
			SortedsetKeys: make(map[string]map[string]float64),
			TTL:           make(map[string]int64),
		}

		// 复制 string keys
		for k, v := range tenant.GetStringKeys() {
			data.StringKeys[k] = v
		}

		// 复制 hash keys
		for k, v := range tenant.GetHashKeys() {
			data.HashKeys[k] = make(map[string]string)
			for fk, fv := range v {
				data.HashKeys[k][fk] = fv
			}
		}

		// 复制 list keys
		for k, v := range tenant.GetListKeys() {
			data.ListKeys[k] = make([]string, len(v))
			copy(data.ListKeys[k], v)
		}

		// 复制 set keys（转换为 []string）
		for k, v := range tenant.GetSetKeys() {
			members := make([]string, 0, len(v))
			for member := range v {
				members = append(members, member)
			}
			data.SetKeys[k] = members
		}

		// 复制 sortedset keys
		for k, v := range tenant.GetSortedsetKeys() {
			data.SortedsetKeys[k] = make(map[string]float64)
			for member, score := range v {
				data.SortedsetKeys[k][member] = score
			}
		}

		// 复制 TTL（转换为秒）
		for k, v := range tenant.GetTTL() {
			data.TTL[k] = int64(v.Seconds())
		}

		tenant.RUnlock()
		format.Tenants[tenant.InstanceID] = data
	}

	// 写入文件
	data, err := json.MarshalIndent(format, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal RDB: %w", err)
	}

	// 先写入临时文件，然后重命名（原子操作）
	tmpPath := r.path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write RDB: %w", err)
	}

	if err := os.Rename(tmpPath, r.path); err != nil {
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
		// 从数据中推断配额（这里简化处理，使用默认值）
		// 实际应该从主站获取或存储在 RDB 中
		memoryLimit := int64(52428800) // 50MB
		qpsLimit := 1000

		tenant := redis.NewTenantStore(instanceID, "", memoryLimit, qpsLimit)
		tenant.Lock()

		keys := make(map[string]string)
		stringKeys := make(map[string]string)
		hashKeys := make(map[string]map[string]string)
		listKeys := make(map[string][]string)
		setKeys := make(map[string]map[string]struct{})
		sortedsetKeys := make(map[string]redis.SortedSet)
		ttl := make(map[string]time.Duration)

		// 恢复 string keys
		for k, v := range tenantData.StringKeys {
			keys[k] = "string"
			stringKeys[k] = v
		}

		// 恢复 hash keys
		for k, v := range tenantData.HashKeys {
			keys[k] = "hash"
			hashKeys[k] = v
		}

		// 恢复 list keys
		for k, v := range tenantData.ListKeys {
			keys[k] = "list"
			listKeys[k] = v
		}

		// 恢复 set keys
		for k, members := range tenantData.SetKeys {
			keys[k] = "set"
			set := make(map[string]struct{})
			for _, member := range members {
				set[member] = struct{}{}
			}
			setKeys[k] = set
		}

		// 恢复 sortedset keys
		for k, v := range tenantData.SortedsetKeys {
			keys[k] = "zset"
			zset := make(redis.SortedSet)
			for member, score := range v {
				zset[member] = score
			}
			sortedsetKeys[k] = zset
		}

		// 恢复 TTL
		for k, seconds := range tenantData.TTL {
			ttl[k] = time.Duration(seconds) * time.Second
		}

		tenant.SetKeys(keys)
		tenant.SetStringKeys(stringKeys)
		tenant.SetHashKeys(hashKeys)
		tenant.SetListKeys(listKeys)
		tenant.SetSetKeys(setKeys)
		tenant.SetSortedsetKeys(sortedsetKeys)
		tenant.SetTTL(ttl)

		// 重新计算内存使用
		var totalBytes int64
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
		tenant.AddMemory(totalBytes)

		tenant.Unlock()

		// 添加到管理器
		r.manager.SetTenant(tenant)
	}

	return nil
}
