package persistence

import (
	"encoding/json"
	"fmt"
	"log"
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
					log.Printf("Error dumping RDB: %v", err)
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
	select {
	case <-r.stopCh:
		// 已经关闭
	default:
		close(r.stopCh)
	}
	// 最后保存一次
	if err := r.Dump(); err != nil {
		log.Printf("Error dumping RDB on stop: %v", err)
	} else {
		log.Printf("RDB dumped successfully to %s", r.path)
	}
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
			Password:       tenant.Password,
			MemoryLimitBytes: tenant.GetMemoryLimit(),
			QPSLimit:         tenant.GetQPSLimit(),
			TPSLimit:         tenant.GetTPSLimit(),
			StringKeys:     make(map[string]string),
			HashKeys:       make(map[string]map[string]string),
			ListKeys:       make(map[string][]string),
			SetKeys:        make(map[string][]string),
			SortedsetKeys:  make(map[string]map[string]float64),
			TTL:            make(map[string]int64),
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

		// 复制 TTL（转换为剩余秒数）
		now := time.Now()
		for k, expireTime := range tenant.GetTTL() {
			if now.Before(expireTime) {
				remaining := expireTime.Sub(now)
				data.TTL[k] = int64(remaining.Seconds())
			}
			// 已过期的 TTL 不保存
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
		// 从持久化数据中恢复配额和密码
		memoryLimit := tenantData.MemoryLimitBytes
		if memoryLimit <= 0 {
			memoryLimit = 67108864 // 默认 64MB（免费套餐）
		}
		qpsLimit := tenantData.QPSLimit
		if qpsLimit <= 0 {
			qpsLimit = 500 // 默认 500 QPS（免费套餐）
		}
		tpsLimit := tenantData.TPSLimit
		if tpsLimit <= 0 {
			tpsLimit = 100 // 默认 100 TPS（免费套餐）
		}
		password := tenantData.Password
		if password == "" {
			password = "" // 如果没有密码，保持为空（可能需要重新设置）
		}

		tenant := redis.NewTenantStore(instanceID, password, memoryLimit, qpsLimit, tpsLimit)
		tenant.Lock()

		keys := make(map[string]string)
		stringKeys := make(map[string]string)
		hashKeys := make(map[string]map[string]string)
		listKeys := make(map[string][]string)
		setKeys := make(map[string]map[string]struct{})
		sortedsetKeys := make(map[string]redis.SortedSet)
		ttl := make(map[string]time.Time)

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

		// 恢复 TTL（转换为绝对时间）
		now := time.Now()
		for k, seconds := range tenantData.TTL {
			if seconds > 0 {
				ttl[k] = now.Add(time.Duration(seconds) * time.Second)
			}
			// seconds <= 0 表示已过期，不恢复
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
		tenant.SetUsedBytesUnsafe(totalBytes)

		tenant.Unlock()

		// 添加到管理器
		r.manager.SetTenant(tenant)
	}

	return nil
}
