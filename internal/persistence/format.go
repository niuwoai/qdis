package persistence

import (
	"time"
)

// RDBFormat RDB 快照格式
type RDBFormat struct {
	Version  int                   `json:"version"`
	DumpedAt time.Time             `json:"dumped_at"`
	Tenants  map[string]TenantData `json:"tenants"`
}

// TenantData 租户数据
type TenantData struct {
	Password         string `json:"password"`
	MemoryLimitBytes int64  `json:"memory_limit_bytes"`
	QPSLimit         int    `json:"qps_limit"`
	TPSLimit         int    `json:"tps_limit"`
	// MaxmemoryPolicy 为空表示 noeviction，兼容本字段出现之前的快照
	MaxmemoryPolicy string `json:"maxmemory_policy,omitempty"`
	// Databases 16 个逻辑数据库 (0-15)，新格式
	Databases map[int]DBData `json:"databases,omitempty"`
	// 兼容旧格式：无 Databases 时，数据在 db0
	StringKeys    map[string]string             `json:"stringKeys,omitempty"`
	HashKeys      map[string]map[string]string  `json:"hashKeys,omitempty"`
	ListKeys      map[string][]string           `json:"listKeys,omitempty"`
	SetKeys       map[string][]string           `json:"setKeys,omitempty"` // 序列化为 []string
	SortedsetKeys map[string]map[string]float64 `json:"sortedsetKeys,omitempty"`
	TTL           map[string]int64              `json:"ttl,omitempty"` // 秒数
}

// StreamEntryData Stream 条目序列化格式
type StreamEntryData struct {
	ID     string            `json:"id"`
	Fields map[string]string `json:"fields"`
}

// DBData 单个逻辑数据库的数据
type DBData struct {
	StringKeys    map[string]string             `json:"stringKeys"`
	HashKeys      map[string]map[string]string  `json:"hashKeys"`
	ListKeys      map[string][]string           `json:"listKeys"`
	SetKeys       map[string][]string           `json:"setKeys"` // 序列化为 []string
	SortedsetKeys map[string]map[string]float64 `json:"sortedsetKeys"`
	StreamKeys    map[string][]StreamEntryData  `json:"streamKeys,omitempty"`
	TTL           map[string]int64              `json:"ttl"` // 秒数
}
