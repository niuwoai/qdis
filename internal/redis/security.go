package redis

import (
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// 安全阈值默认值。
//
// 这些限制都是按「来源 IP」统计的。生产环境里客户端往往集中在少量应用服务器，
// 或整体位于 NAT / 负载均衡之后，同一个 IP 承载成百上千条连接是常态，
// 因此默认值必须足够宽松——否则一次连接池重连风暴就会把整片客户端拒之门外。
// 直接暴露在公网的部署应通过环境变量调低。
const (
	// DefaultMaxConnPerIP 单 IP 最大连接数
	DefaultMaxConnPerIP = 10000
	// DefaultUnauthCmdPerSec 未认证命令每 IP 每秒上限
	DefaultUnauthCmdPerSec = 1000
	// DefaultAuthMaxFailures AUTH 连续失败多少次后锁定该 IP
	DefaultAuthMaxFailures = 100
	// DefaultAuthLockoutSeconds AUTH 锁定时长（秒）
	DefaultAuthLockoutSeconds = 60
)

// SecurityLimits 是可在启动时下发的安全阈值。
type SecurityLimits struct {
	MaxConnPerIP       int
	UnauthCmdPerSec    int
	AuthMaxFailures    int
	AuthLockoutSeconds int
}

// DefaultSecurityLimits 返回默认阈值。
func DefaultSecurityLimits() SecurityLimits {
	return SecurityLimits{
		MaxConnPerIP:       DefaultMaxConnPerIP,
		UnauthCmdPerSec:    DefaultUnauthCmdPerSec,
		AuthMaxFailures:    DefaultAuthMaxFailures,
		AuthLockoutSeconds: DefaultAuthLockoutSeconds,
	}
}

var currentLimits = func() atomic.Value {
	var v atomic.Value
	v.Store(DefaultSecurityLimits())
	return v
}()

// ConfigureSecurity 覆盖安全阈值，非正数的字段保持默认值。由启动流程调用。
func ConfigureSecurity(limits SecurityLimits) {
	effective := DefaultSecurityLimits()
	if limits.MaxConnPerIP > 0 {
		effective.MaxConnPerIP = limits.MaxConnPerIP
	}
	if limits.UnauthCmdPerSec > 0 {
		effective.UnauthCmdPerSec = limits.UnauthCmdPerSec
	}
	if limits.AuthMaxFailures > 0 {
		effective.AuthMaxFailures = limits.AuthMaxFailures
	}
	if limits.AuthLockoutSeconds > 0 {
		effective.AuthLockoutSeconds = limits.AuthLockoutSeconds
	}
	currentLimits.Store(effective)
}

func activeLimits() SecurityLimits {
	return currentLimits.Load().(SecurityLimits)
}

// authFailTracker 记录 AUTH 失败次数与锁定状态
type authFailTracker struct {
	failCount   int
	lockUntil   time.Time
	windowStart time.Time
}

// SecurityGuard 安全防护
type SecurityGuard struct {
	mu sync.RWMutex

	// AUTH 失败追踪：IP -> 失败记录
	authFails map[string]*authFailTracker
	// 未认证命令限速：IP -> [秒级窗口计数]
	unauthCmdCounts map[string]int
	unauthCmdWindow map[string]time.Time
	lastCleanup     time.Time
}

var globalGuard = &SecurityGuard{
	authFails:       make(map[string]*authFailTracker),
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
// 使用 connCtxs 实时计数，避免手动增减导致已断连接未及时摘除
func (g *SecurityGuard) CanAcceptConnection(connAddr string) bool {
	ip := extractIP(connAddr)
	return countConnectionsByIP(ip) < activeLimits().MaxConnPerIP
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
	g.cleanupExpiredLocked(now)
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
	limits := activeLimits()
	if t.failCount >= limits.AuthMaxFailures {
		t.lockUntil = now.Add(time.Duration(limits.AuthLockoutSeconds) * time.Second)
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
	g.cleanupExpiredLocked(now)
	win, ok := g.unauthCmdWindow[ip]
	if !ok || now.Sub(win) >= time.Second {
		g.unauthCmdCounts[ip] = 1
		g.unauthCmdWindow[ip] = now
		return false
	}

	g.unauthCmdCounts[ip]++
	if g.unauthCmdCounts[ip] > activeLimits().UnauthCmdPerSec {
		return true
	}
	return false
}

func (g *SecurityGuard) cleanupExpiredLocked(now time.Time) {
	if !g.lastCleanup.IsZero() && now.Sub(g.lastCleanup) < time.Minute {
		return
	}
	g.lastCleanup = now

	for ip, tracker := range g.authFails {
		windowExpired := now.Sub(tracker.windowStart) > time.Duration(activeLimits().AuthLockoutSeconds)*time.Second
		lockExpired := tracker.lockUntil.IsZero() || now.After(tracker.lockUntil)
		if windowExpired && lockExpired {
			delete(g.authFails, ip)
		}
	}
	for ip, win := range g.unauthCmdWindow {
		if now.Sub(win) > time.Minute {
			delete(g.unauthCmdWindow, ip)
			delete(g.unauthCmdCounts, ip)
		}
	}
}
