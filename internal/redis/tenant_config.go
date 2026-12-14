package redis

import (
	"crypto/rand"
	"errors"
)

// TenantConfig 是一次发布的完整配额，不包含认证材料。版本仅在当前
// 租户实例内有效，重建或恢复后旧客户端必须重新读取。
type TenantConfig struct {
	Version string
	Memory  int64
	QPS     int
	TPS     int
	Policy  EvictionPolicy
}

type TenantPatch struct {
	Version  *string
	Memory   *int64
	QPS      *int
	TPS      *int
	Policy   *EvictionPolicy
	Password *string `json:"-"`
}

var (
	ErrConfigConflict = errors.New("tenant configuration changed")
	ErrBelowUsage     = errors.New("memory_limit_bytes cannot be less than current used bytes")
	ErrInvalidConfig  = errors.New("invalid tenant configuration")
)

func (ts *TenantStore) Config() TenantConfig { return *ts.config.Load() }

// 初始化和离线恢复也通过同一指针发布，调用者可能已持有数据锁。
func (ts *TenantStore) changeConfig(change func(*TenantConfig)) {
	for {
		old := ts.config.Load()
		next := *old
		change(&next)
		next.Version = rand.Text()
		if ts.config.CompareAndSwap(old, &next) {
			return
		}
	}
}

// PatchTenant 的调用方先取得 AOF 顺序屏障（启用时）。持有 manager 读锁
// 防止同名租户被替换，数据锁使校验用量、写日志、发布配置之间不能插入写入。
// persist 为 nil 表示回放历史记录，不能按当前用量重新否决已经生效的变更。
func (tm *TenantManager) PatchTenant(id string, patch TenantPatch, persist func() error) (TenantConfig, int64, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	ts := tm.tenants[id]
	if ts == nil {
		return TenantConfig{}, 0, ErrTenantNotFound
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	next := ts.Config()
	if patch.Version != nil && next.Version != *patch.Version {
		return TenantConfig{}, ts.usedBytes, ErrConfigConflict
	}
	if patch.Memory != nil {
		if *patch.Memory <= 0 {
			return TenantConfig{}, ts.usedBytes, ErrInvalidConfig
		}
		if persist != nil && *patch.Memory < ts.usedBytes {
			return TenantConfig{}, ts.usedBytes, ErrBelowUsage
		}
		next.Memory = *patch.Memory
	}
	if patch.QPS != nil {
		if *patch.QPS <= 0 {
			return TenantConfig{}, ts.usedBytes, ErrInvalidConfig
		}
		next.QPS = *patch.QPS
	}
	if patch.TPS != nil {
		if *patch.TPS <= 0 {
			return TenantConfig{}, ts.usedBytes, ErrInvalidConfig
		}
		next.TPS = *patch.TPS
	}
	if patch.Policy != nil {
		next.Policy = *patch.Policy
	}
	if patch.Password != nil && *patch.Password == "" {
		return TenantConfig{}, ts.usedBytes, ErrInvalidConfig
	}
	if persist != nil {
		if err := persist(); err != nil {
			return TenantConfig{}, ts.usedBytes, err
		}
	}
	if patch.Password != nil {
		ts.Password = *patch.Password
	}
	next.Version = rand.Text()
	ts.config.Store(&next)
	return next, ts.usedBytes, nil
}
