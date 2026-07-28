package redis

import (
	"sync"
)

// PubSubHub 单个租户的 Pub/Sub 订阅空间
type PubSubHub struct {
	mu       sync.RWMutex
	channels map[string]map[*subscriber]struct{} // channel -> subscribers
	patterns map[string]map[*subscriber]struct{} // pattern -> subscribers (PSUBSCRIBE)
	// subscriber -> channels/patterns 反向索引，用于连接关闭时快速清理
	subChannels map[*subscriber]map[string]struct{}
	subPatterns map[*subscriber]map[string]struct{}
}

// PubSubManager 按租户管理 Pub/Sub
type PubSubManager struct {
	hubs map[string]*PubSubHub // instanceID -> hub
	mu   sync.RWMutex
}

// NewPubSubManager 创建 Pub/Sub 管理器
func NewPubSubManager() *PubSubManager {
	return &PubSubManager{
		hubs: make(map[string]*PubSubHub),
	}
}

// getOrCreateHub 获取或创建租户的 hub
func (m *PubSubManager) getOrCreateHub(instanceID string) *PubSubHub {
	m.mu.RLock()
	hub, ok := m.hubs[instanceID]
	m.mu.RUnlock()
	if ok {
		return hub
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if hub, ok = m.hubs[instanceID]; ok {
		return hub
	}
	hub = &PubSubHub{
		channels:    make(map[string]map[*subscriber]struct{}),
		patterns:    make(map[string]map[*subscriber]struct{}),
		subChannels: make(map[*subscriber]map[string]struct{}),
		subPatterns: make(map[*subscriber]map[string]struct{}),
	}
	m.hubs[instanceID] = hub
	return hub
}

// Subscribe 订阅 channel
func (m *PubSubManager) Subscribe(sub *subscriber, channel string) {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if hub.channels[channel] == nil {
		hub.channels[channel] = make(map[*subscriber]struct{})
	}
	hub.channels[channel][sub] = struct{}{}

	if hub.subChannels[sub] == nil {
		hub.subChannels[sub] = make(map[string]struct{})
	}
	hub.subChannels[sub][channel] = struct{}{}
}

// Unsubscribe 取消订阅 channel
func (m *PubSubManager) Unsubscribe(sub *subscriber, channel string) {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if subs, ok := hub.channels[channel]; ok {
		delete(subs, sub)
		if len(subs) == 0 {
			delete(hub.channels, channel)
		}
	}
	if chs, ok := hub.subChannels[sub]; ok {
		delete(chs, channel)
		if len(chs) == 0 {
			delete(hub.subChannels, sub)
		}
	}
}

// PSubscribe 按 pattern 订阅
func (m *PubSubManager) PSubscribe(sub *subscriber, pattern string) {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if hub.patterns[pattern] == nil {
		hub.patterns[pattern] = make(map[*subscriber]struct{})
	}
	hub.patterns[pattern][sub] = struct{}{}

	if hub.subPatterns[sub] == nil {
		hub.subPatterns[sub] = make(map[string]struct{})
	}
	hub.subPatterns[sub][pattern] = struct{}{}
}

// PUnsubscribe 取消 pattern 订阅
func (m *PubSubManager) PUnsubscribe(sub *subscriber, pattern string) {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if subs, ok := hub.patterns[pattern]; ok {
		delete(subs, sub)
		if len(subs) == 0 {
			delete(hub.patterns, pattern)
		}
	}
	if pats, ok := hub.subPatterns[sub]; ok {
		delete(pats, pattern)
		if len(pats) == 0 {
			delete(hub.subPatterns, sub)
		}
	}
}

// pubTarget 是一次投递的目标；pattern 为空表示按 channel 直接订阅。
type pubTarget struct {
	sub     *subscriber
	pattern string
}

// Publish 向租户的 channel 发布消息，返回收到消息的订阅者数量。
//
// 投递分两步：先在锁内快照目标列表，再在锁外逐个入队。
// 入队是非阻塞的（见 subscriber.enqueue），因此慢消费者既不会阻塞发布者，
// 也不会连累 hub 上的其他订阅者。
func (m *PubSubManager) Publish(instanceID, channel, message string) int {
	hub := m.getOrCreateHub(instanceID)

	hub.mu.RLock()
	targets := make([]pubTarget, 0, len(hub.channels[channel]))
	for sub := range hub.channels[channel] {
		targets = append(targets, pubTarget{sub: sub})
	}
	for pattern, patSubs := range hub.patterns {
		if !matchGlobPattern(pattern, channel) {
			continue
		}
		for sub := range patSubs {
			targets = append(targets, pubTarget{sub: sub, pattern: pattern})
		}
	}
	hub.mu.RUnlock()

	count := 0
	for _, t := range targets {
		var delivered bool
		if t.pattern == "" {
			delivered = t.sub.pushMessage(channel, message)
		} else {
			delivered = t.sub.pushPMessage(t.pattern, channel, message)
		}
		if delivered {
			count++
		}
	}
	return count
}

// Channels 返回租户的活跃 channel 列表（有订阅者的）
func (m *PubSubManager) Channels(instanceID string, pattern string) []string {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()

	var result []string
	for ch := range hub.channels {
		if pattern == "" || matchGlobPattern(pattern, ch) {
			result = append(result, ch)
		}
	}
	return result
}

// NumSub 返回指定 channels 的订阅数
func (m *PubSubManager) NumSub(instanceID string, channels []string) map[string]int {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()

	result := make(map[string]int)
	for _, ch := range channels {
		result[ch] = len(hub.channels[ch])
	}
	return result
}

// NumPat 返回租户的 pattern 订阅数
func (m *PubSubManager) NumPat(instanceID string) int {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return len(hub.patterns)
}

// SubChannels 返回该订阅者已订阅的 channels（用于 UNSUBSCRIBE 无参数）
func (m *PubSubManager) SubChannels(sub *subscriber) []string {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return keysOf(hub.subChannels[sub])
}

// SubPatterns 返回该订阅者已订阅的 patterns
func (m *PubSubManager) SubPatterns(sub *subscriber) []string {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return keysOf(hub.subPatterns[sub])
}

// SubCount 返回该订阅者当前的订阅总数（channel + pattern），
// 即 (P)SUBSCRIBE / (P)UNSUBSCRIBE 回复里的第三个字段。
func (m *PubSubManager) SubCount(sub *subscriber) int {
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return len(hub.subChannels[sub]) + len(hub.subPatterns[sub])
}

func keysOf(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// RemoveSubscriber 连接关闭时移除该订阅者的所有订阅
func (m *PubSubManager) RemoveSubscriber(sub *subscriber) {
	if sub == nil || sub.instanceID == "" {
		return
	}
	hub := m.getOrCreateHub(sub.instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	for ch := range hub.subChannels[sub] {
		if subs, ok := hub.channels[ch]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(hub.channels, ch)
			}
		}
	}
	delete(hub.subChannels, sub)

	for pat := range hub.subPatterns[sub] {
		if subs, ok := hub.patterns[pat]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(hub.patterns, pat)
			}
		}
	}
	delete(hub.subPatterns, sub)
}
