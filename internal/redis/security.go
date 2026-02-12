package redis

import (
	"net"
	"strings"
	"sync"
	"time"
)

// 安全相关常量（可通过环境变量覆盖）
const (
	// MaxConnPerIP 单 IP 最大连接数
	MaxConnPerIP = 50
	// AuthMaxFailures AUTH 失败多少次后锁定
	AuthMaxFailures = 5
	// AuthLockoutDuration 锁定时长
	AuthLockoutDuration = 5 * time.Minute
	// UnauthCmdPerSec 未认证命令（PING/AUTH）每 IP 每秒上限
	UnauthCmdPerSec = 20
)

// authFailTracker 记录 AUTH 失败次数与锁定状态
type authFailTracker struct {
	failCount   int
	lockUntil   time.Time
	windowStart time.Time
}

// connCounter 连接计数
type connCounter struct {
	count int
}

// SecurityGuard 安全防护
type SecurityGuard struct {
	mu sync.RWMutex

	// AUTH 失败追踪：IP -> 失败记录
	authFails map[string]*authFailTracker
	// 每 IP 连接数
	connCounts map[string]*connCounter
	// 未认证命令限速：IP -> [秒级窗口计数]
	unauthCmdCounts map[string]int
	unauthCmdWindow map[string]time.Time
}

var globalGuard = &SecurityGuard{
	authFails:       make(map[string]*authFailTracker),
	connCounts:      make(map[string]*connCounter),
	unauthCmdCounts: make(map[string]int),
	unauthCmdWindow: make(map[string]time.Time),
}

// extractIP 从 RemoteAddr (如 "192.168.1.1:12345") 提取 IP
func extractIP(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return strings.Split(addr, ":")[0]
	}
	return host
}

// CanAcceptConnection 检查是否允许新连接（单 IP 连接数）
func (g *SecurityGuard) CanAcceptConnection(connAddr string) bool {
	ip := extractIP(connAddr)
	g.mu.Lock()
	defer g.mu.Unlock()

	c, ok := g.connCounts[ip]
	if !ok {
		g.connCounts[ip] = &connCounter{count: 1}
		return true
	}
	if c.count >= MaxConnPerIP {
		return false
	}
	c.count++
	return true
}

// OnConnectionClosed 连接关闭时减少计数
func (g *SecurityGuard) OnConnectionClosed(connAddr string) {
	ip := extractIP(connAddr)
	g.mu.Lock()
	defer g.mu.Unlock()

	c, ok := g.connCounts[ip]
	if !ok {
		return
	}
	c.count--
	if c.count <= 0 {
		delete(g.connCounts, ip)
	}
}

// IsAuthLocked 检查该 IP 是否因 AUTH 失败过多被锁定
func (g *SecurityGuard) IsAuthLocked(connAddr string) bool {
	ip := extractIP(connAddr)
	g.mu.RLock()
	defer g.mu.RUnlock()

	t, ok := g.authFails[ip]
	if !ok {
		return false
	}
	if time.Now().Before(t.lockUntil) {
		return true
	}
	return false
}

// RecordAuthFailure 记录 AUTH 失败，返回是否已锁定
func (g *SecurityGuard) RecordAuthFailure(connAddr string) bool {
	ip := extractIP(connAddr)
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	t, ok := g.authFails[ip]
	if !ok {
		g.authFails[ip] = &authFailTracker{
			failCount:   1,
			windowStart: now,
		}
		return false
	}

	// 超过 1 分钟窗口则重置
	if now.Sub(t.windowStart) > time.Minute {
		t.failCount = 1
		t.windowStart = now
		return false
	}

	t.failCount++
	if t.failCount >= AuthMaxFailures {
		t.lockUntil = now.Add(AuthLockoutDuration)
		return true
	}
	return false
}

// RecordAuthSuccess 认证成功时清除失败记录
func (g *SecurityGuard) RecordAuthSuccess(connAddr string) {
	ip := extractIP(connAddr)
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.authFails, ip)
}

// CheckUnauthCmdRate 检查未认证命令速率，超限返回 true
func (g *SecurityGuard) CheckUnauthCmdRate(connAddr string) bool {
	ip := extractIP(connAddr)
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	win, ok := g.unauthCmdWindow[ip]
	if !ok || now.Sub(win) >= time.Second {
		g.unauthCmdCounts[ip] = 1
		g.unauthCmdWindow[ip] = now
		return false
	}

	g.unauthCmdCounts[ip]++
	if g.unauthCmdCounts[ip] > UnauthCmdPerSec {
		return true
	}
	return false
}
