package redis

import (
	"sync"

	"github.com/tidwall/redcon"
)

// PubSubHub 单个租户的 Pub/Sub 订阅空间
type PubSubHub struct {
	mu       sync.RWMutex
	channels map[string]map[redcon.Conn]struct{} // channel -> subscribers
	patterns map[string]map[redcon.Conn]struct{} // pattern -> subscribers (PSUBSCRIBE)
	// conn -> channels/patterns 反向索引，用于连接关闭时快速清理
	connChannels map[redcon.Conn]map[string]struct{}
	connPatterns map[redcon.Conn]map[string]struct{}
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
		channels:     make(map[string]map[redcon.Conn]struct{}),
		patterns:     make(map[string]map[redcon.Conn]struct{}),
		connChannels: make(map[redcon.Conn]map[string]struct{}),
		connPatterns: make(map[redcon.Conn]map[string]struct{}),
	}
	m.hubs[instanceID] = hub
	return hub
}

// Subscribe 订阅 channel
func (m *PubSubManager) Subscribe(instanceID string, conn redcon.Conn, channel string) {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if hub.channels[channel] == nil {
		hub.channels[channel] = make(map[redcon.Conn]struct{})
	}
	hub.channels[channel][conn] = struct{}{}

	if hub.connChannels[conn] == nil {
		hub.connChannels[conn] = make(map[string]struct{})
	}
	hub.connChannels[conn][channel] = struct{}{}
}

// Unsubscribe 取消订阅 channel
func (m *PubSubManager) Unsubscribe(instanceID string, conn redcon.Conn, channel string) {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if subs, ok := hub.channels[channel]; ok {
		delete(subs, conn)
		if len(subs) == 0 {
			delete(hub.channels, channel)
		}
	}
	if chs, ok := hub.connChannels[conn]; ok {
		delete(chs, channel)
		if len(chs) == 0 {
			delete(hub.connChannels, conn)
		}
	}
}

// PSubscribe 按 pattern 订阅
func (m *PubSubManager) PSubscribe(instanceID string, conn redcon.Conn, pattern string) {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if hub.patterns[pattern] == nil {
		hub.patterns[pattern] = make(map[redcon.Conn]struct{})
	}
	hub.patterns[pattern][conn] = struct{}{}

	if hub.connPatterns[conn] == nil {
		hub.connPatterns[conn] = make(map[string]struct{})
	}
	hub.connPatterns[conn][pattern] = struct{}{}
}

// PUnsubscribe 取消 pattern 订阅
func (m *PubSubManager) PUnsubscribe(instanceID string, conn redcon.Conn, pattern string) {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	if subs, ok := hub.patterns[pattern]; ok {
		delete(subs, conn)
		if len(subs) == 0 {
			delete(hub.patterns, pattern)
		}
	}
	if pats, ok := hub.connPatterns[conn]; ok {
		delete(pats, pattern)
		if len(pats) == 0 {
			delete(hub.connPatterns, conn)
		}
	}
}

// Publish 向租户的 channel 发布消息，返回接收者数量
func (m *PubSubManager) Publish(instanceID string, channel string, message string) int {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	subs, ok := hub.channels[channel]
	if !ok {
		subs = make(map[redcon.Conn]struct{})
	}
	// 复制 conn 列表，避免持锁时写 conn
	conns := make([]redcon.Conn, 0, len(subs))
	for c := range subs {
		conns = append(conns, c)
	}
	hub.mu.RUnlock()

	count := 0
	for _, conn := range conns {
		conn.WriteArray(3)
		conn.WriteBulkString("message")
		conn.WriteBulkString(channel)
		conn.WriteBulkString(message)
		count++
	}

	// 同时通知 pattern 订阅者（channel 需匹配 pattern）
	hub.mu.RLock()
	for pattern, patSubs := range hub.patterns {
		if matchGlob(pattern, channel) {
			for c := range patSubs {
				conn := c
				conn.WriteArray(4)
				conn.WriteBulkString("pmessage")
				conn.WriteBulkString(pattern)
				conn.WriteBulkString(channel)
				conn.WriteBulkString(message)
				count++
			}
		}
	}
	hub.mu.RUnlock()

	return count
}

// Channels 返回租户的活跃 channel 列表（有订阅者的）
func (m *PubSubManager) Channels(instanceID string, pattern string) []string {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()

	var result []string
	for ch := range hub.channels {
		if pattern == "" || matchGlob(pattern, ch) {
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

// GetConnChannels 返回连接订阅的 channels（用于 UNSUBSCRIBE 无参数）
func (m *PubSubManager) GetConnChannels(instanceID string, conn redcon.Conn) []string {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	chs, ok := hub.connChannels[conn]
	if !ok {
		return nil
	}
	result := make([]string, 0, len(chs))
	for ch := range chs {
		result = append(result, ch)
	}
	return result
}

// GetConnPatterns 返回连接订阅的 patterns
func (m *PubSubManager) GetConnPatterns(instanceID string, conn redcon.Conn) []string {
	hub := m.getOrCreateHub(instanceID)
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	pats, ok := hub.connPatterns[conn]
	if !ok {
		return nil
	}
	result := make([]string, 0, len(pats))
	for p := range pats {
		result = append(result, p)
	}
	return result
}

// RemoveConn 连接关闭时移除该连接的所有订阅
func (m *PubSubManager) RemoveConn(conn redcon.Conn, instanceID string) {
	if instanceID == "" {
		// 未认证连接，无需清理
		return
	}
	hub := m.getOrCreateHub(instanceID)
	hub.mu.Lock()
	defer hub.mu.Unlock()

	for ch := range hub.connChannels[conn] {
		if subs, ok := hub.channels[ch]; ok {
			delete(subs, conn)
			if len(subs) == 0 {
				delete(hub.channels, ch)
			}
		}
	}
	delete(hub.connChannels, conn)

	for pat := range hub.connPatterns[conn] {
		if subs, ok := hub.patterns[pat]; ok {
			delete(subs, conn)
			if len(subs) == 0 {
				delete(hub.patterns, pat)
			}
		}
	}
	delete(hub.connPatterns, conn)
}

// matchGlob Redis 风格 glob：* 匹配任意序列，? 匹配单字符
func matchGlob(pattern, s string) bool {
	return matchGlobAt(pattern, 0, s, 0)
}

func matchGlobAt(pattern string, pi int, s string, si int) bool {
	for pi < len(pattern) {
		if pattern[pi] == '*' {
			pi++
			if pi >= len(pattern) {
				return true
			}
			for si <= len(s) {
				if matchGlobAt(pattern, pi, s, si) {
					return true
				}
				si++
			}
			return false
		}
		if si >= len(s) {
			return false
		}
		if pattern[pi] == '?' || pattern[pi] == s[si] {
			pi++
			si++
			continue
		}
		return false
	}
	return si == len(s)
}
