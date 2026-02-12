package persistence

import (
	"time"
)

// RDBFormat RDB 快照格式
type RDBFormat struct {
	Version  int                    `json:"version"`
	DumpedAt time.Time              `json:"dumped_at"`
	Tenants  map[string]TenantData  `json:"tenants"`
}

// TenantData 租户数据
type TenantData struct {
	Password      string                         `json:"password"`
	MemoryLimitBytes int64                       `json:"memory_limit_bytes"`
	QPSLimit         int                         `json:"qps_limit"`
	TPSLimit         int                         `json:"tps_limit"`
	StringKeys    map[string]string              `json:"stringKeys"`
	HashKeys      map[string]map[string]string  `json:"hashKeys"`
	ListKeys      map[string][]string            `json:"listKeys"`
	SetKeys       map[string][]string            `json:"setKeys"` // 序列化为 []string
	SortedsetKeys map[string]map[string]float64 `json:"sortedsetKeys"`
	TTL           map[string]int64               `json:"ttl"` // 秒数
}
