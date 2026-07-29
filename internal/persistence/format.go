package persistence

import (
	"encoding/json"
	"fmt"
	"sort"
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

// StreamEntryData Stream 条目序列化格式。
//
// Fields 存成扁平的 field/value 交替切片，因为 Stream 的字段是有序的
// ——早先存成 map 会在每次读取时打乱顺序。旧快照里的 fields 是个 JSON
// 对象，UnmarshalJSON 兼容读取，见下。
type StreamEntryData struct {
	ID     string   `json:"id"`
	Fields []string `json:"fields"`
}

// UnmarshalJSON 同时接受新旧两种 fields 形态。
//
// 旧快照存的是无序的对象，读回来时按字段名排序——顺序信息本来就没写进去，
// 排序至少保证同一份快照每次加载得到同样的结果，不会因为 map 遍历而抖动。
func (e *StreamEntryData) UnmarshalJSON(data []byte) error {
	var probe struct {
		ID     string          `json:"id"`
		Fields json.RawMessage `json:"fields"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	e.ID = probe.ID
	if len(probe.Fields) == 0 {
		e.Fields = nil
		return nil
	}

	var flat []string
	if err := json.Unmarshal(probe.Fields, &flat); err == nil {
		e.Fields = flat
		return nil
	}

	var legacy map[string]string
	if err := json.Unmarshal(probe.Fields, &legacy); err != nil {
		return fmt.Errorf("stream entry %s: fields 既不是数组也不是对象: %w", probe.ID, err)
	}
	names := make([]string, 0, len(legacy))
	for k := range legacy {
		names = append(names, k)
	}
	sort.Strings(names)
	e.Fields = make([]string, 0, len(legacy)*2)
	for _, k := range names {
		e.Fields = append(e.Fields, k, legacy[k])
	}
	return nil
}

// StreamPendingData 是 PEL 中一条待确认记录的序列化形式。
type StreamPendingData struct {
	ID            string `json:"id"`
	Consumer      string `json:"consumer"`
	DeliveryTime  int64  `json:"deliveryTime"`
	DeliveryCount int64  `json:"deliveryCount"`
}

// StreamConsumerData 是一个消费者的序列化形式。
type StreamConsumerData struct {
	Name       string `json:"name"`
	SeenTime   int64  `json:"seenTime"`
	ActiveTime int64  `json:"activeTime"`
}

// StreamGroupData 是一个消费组的序列化形式。
type StreamGroupData struct {
	Name             string               `json:"name"`
	LastDelivered    string               `json:"lastDelivered"`
	EntriesRead      int64                `json:"entriesRead"`
	EntriesReadValid bool                 `json:"entriesReadValid,omitempty"`
	Pending          []StreamPendingData  `json:"pending,omitempty"`
	Consumers        []StreamConsumerData `json:"consumers,omitempty"`
}

// StreamData 是一条流的完整序列化形式。
//
// 早先只存条目数组，于是重启后 LastID 与消费组全部丢失：LastID 丢了会让
// XADD 生成出比已删条目还小的 ID，消费组丢了则是待确认消息静默消失。
type StreamData struct {
	Entries      []StreamEntryData `json:"entries"`
	LastID       string            `json:"lastId,omitempty"`
	MaxDeletedID string            `json:"maxDeletedId,omitempty"`
	EntriesAdded uint64            `json:"entriesAdded,omitempty"`
	Groups       []StreamGroupData `json:"groups,omitempty"`
}

// DBData 单个逻辑数据库的数据
type DBData struct {
	StringKeys    map[string]string             `json:"stringKeys"`
	HashKeys      map[string]map[string]string  `json:"hashKeys"`
	ListKeys      map[string][]string           `json:"listKeys"`
	SetKeys       map[string][]string           `json:"setKeys"` // 序列化为 []string
	SortedsetKeys map[string]map[string]float64 `json:"sortedsetKeys"`
	StreamKeys    map[string]StreamData         `json:"streamKeys,omitempty"`
	TTL           map[string]int64              `json:"ttl"` // 秒数
}

// UnmarshalJSON 兼容旧快照里 streamKeys 直接是条目数组的形态。
func (d *StreamData) UnmarshalJSON(data []byte) error {
	// 旧格式：{"key": [ {id, fields}, ... ]}
	var legacy []StreamEntryData
	if err := json.Unmarshal(data, &legacy); err == nil {
		d.Entries = legacy
		if len(legacy) > 0 {
			d.LastID = legacy[len(legacy)-1].ID
		}
		return nil
	}
	type alias StreamData
	var v alias
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	*d = StreamData(v)
	return nil
}
