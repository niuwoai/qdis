# 内存泄漏修复计划

## 关键问题

### TTL 存储方式错误

当前代码中，TTL 存储的是 `time.Duration`（相对时间），而不是过期时间（绝对时间）：

```go
ttl map[string]time.Duration  // 错误：无法判断是否过期
```

这导致：
1. 无法判断键是否已过期
2. 过期键永远不会被清理
3. 访问过期键时无法检测

## 修复方案

### 1. 修改 TTL 存储方式

将 `ttl` 从 `map[string]time.Duration` 改为 `map[string]time.Time`（存储过期时间）：

```go
// tenant.go
ttl map[string]time.Time  // 存储过期时间（绝对时间）
```

### 2. 修改 EXPIRE 命令

```go
// cmd_key.go - cmdExpire
if seconds > 0 {
    tenant.ttl[key] = time.Now().Add(time.Duration(seconds) * time.Second)
} else {
    delete(tenant.ttl, key)
}
```

### 3. 修改 TTL/PTTL 命令

```go
// cmd_key.go - cmdTTL
if expireTime, ok := tenant.ttl[key]; ok {
    remaining := expireTime.Sub(time.Now())
    if remaining <= 0 {
        // 已过期，删除键
        tenant.DeleteKey(key)
        conn.WriteInt(-2) // key not exists
        return
    }
    conn.WriteInt(int(remaining.Seconds()))
} else {
    conn.WriteInt(-1) // no TTL
}
```

### 4. 添加过期键检查辅助函数

```go
// tenant.go
func (ts *TenantStore) isKeyExpired(key string) bool {
    ts.mu.RLock()
    defer ts.mu.RUnlock()
    
    if expireTime, ok := ts.ttl[key]; ok {
        return time.Now().After(expireTime)
    }
    return false
}

func (ts *TenantStore) checkAndDeleteExpired(key string) bool {
    ts.mu.Lock()
    defer ts.mu.Unlock()
    
    if expireTime, ok := ts.ttl[key]; ok {
        if time.Now().After(expireTime) {
            ts.DeleteKey(key)
            return true
        }
    }
    return false
}
```

### 5. 在访问键时检查过期

在所有访问键的命令中添加过期检查：

- `cmdGet`: 检查过期
- `cmdExists`: 检查过期
- `cmdHGet`: 检查过期
- `cmdLRange`: 检查过期
- 等等...

### 6. 添加后台清理 goroutine

```go
// tenant.go
func (ts *TenantStore) startExpirationCleaner() {
    go func() {
        ticker := time.NewTicker(1 * time.Second)
        defer ticker.Stop()
        
        for {
            select {
            case <-ticker.C:
                ts.cleanExpiredKeys()
            case <-ts.stopCh:
                return
            }
        }
    }()
}

func (ts *TenantStore) cleanExpiredKeys() {
    ts.mu.Lock()
    defer ts.mu.Unlock()
    
    now := time.Now()
    expiredKeys := make([]string, 0)
    
    for key, expireTime := range ts.ttl {
        if now.After(expireTime) {
            expiredKeys = append(expiredKeys, key)
        }
    }
    
    for _, key := range expiredKeys {
        ts.DeleteKey(key)
    }
}
```

### 7. 修复 connCtxs 泄漏

添加定期清理机制：

```go
// auth.go
func cleanupStaleConnections() {
    connMu.Lock()
    defer connMu.Unlock()
    
    // 检查连接是否仍然有效
    // redcon.Conn 可能需要提供 IsClosed() 方法
    // 如果没有，可以添加最后访问时间
}
```

或者依赖 redcon 的连接管理，确保 OnClose 总是被调用。

### 8. 修复持久化中的 TTL

```go
// persistence/rdb.go
// 存储时转换为秒数（相对于当前时间）
data.TTL[k] = int64(v.Sub(time.Now()).Seconds())

// 加载时恢复为绝对时间
ttl[k] = time.Now().Add(time.Duration(seconds) * time.Second)
```

## 实施步骤

1. 修改 TTL 存储类型（`time.Duration` → `time.Time`）
2. 更新所有使用 TTL 的代码
3. 添加过期检查逻辑
4. 添加后台清理 goroutine
5. 更新持久化逻辑
6. 测试验证

## 测试要点

1. 设置 TTL 后，等待过期，验证键被自动删除
2. 访问过期键，验证返回不存在
3. 长期运行，验证内存不会无限增长
4. 持久化后加载，验证 TTL 正确恢复
