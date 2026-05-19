package redis

import (
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// 安全相关常量（可通过环境变量覆盖）
var (
	// MaxConnPerIP 单 IP 最大连接数，可通过 MAX_CONN_PER_IP 环境变量覆盖
	MaxConnPerIP = getMaxConnPerIP()
)

func getMaxConnPerIP() int {
	if v := os.Getenv("MAX_CONN_PER_IP"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 50
}

const (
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
	return countConnectionsByIP(ip) < MaxConnPerIP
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
	g.cleanupExpiredLocked(now)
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

func (g *SecurityGuard) cleanupExpiredLocked(now time.Time) {
	if !g.lastCleanup.IsZero() && now.Sub(g.lastCleanup) < time.Minute {
		return
	}
	g.lastCleanup = now

	for ip, tracker := range g.authFails {
		windowExpired := now.Sub(tracker.windowStart) > AuthLockoutDuration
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
