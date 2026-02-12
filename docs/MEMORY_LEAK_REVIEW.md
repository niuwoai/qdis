# 内存泄漏审查报告

## 发现的问题

### 1. TTL 过期键未自动清理 ⚠️ 严重

**问题描述**：
- 代码中设置了 TTL（`cmdExpire`），但没有后台 goroutine 来清理过期的键
- 过期键会一直占用内存，导致内存泄漏

**影响**：
- 长期运行后，过期键会积累，占用大量内存
- 违反 Redis 的 TTL 语义

**修复方案**：
- 添加后台 goroutine，定期检查并清理过期键
- 在访问键时（GET、EXISTS 等）也检查 TTL

### 2. 访问键时未检查 TTL ⚠️ 严重

**问题描述**：
- `cmdGet`、`cmdExists` 等命令没有检查键是否已过期
- 过期键仍然可以被访问

**影响**：
- 违反 Redis 语义
- 用户可能访问到已过期的数据

**修复方案**：
- 在访问键前检查 TTL
- 如果已过期，删除键并返回不存在

### 3. connCtxs map 可能泄漏 ⚠️ 中等

**问题描述**：
- `connCtxs` 是全局 map，存储连接上下文
- 如果连接异常断开（网络问题、客户端崩溃），`OnClose` 回调可能不会被调用
- 导致 map 中积累无效条目

**影响**：
- 长期运行后，map 可能积累大量无效条目
- 虽然每个条目很小，但数量多时仍会占用内存

**修复方案**：
- 添加定期清理机制，移除无效连接
- 或者使用 weak reference（Go 不支持，需要其他方案）
- 或者依赖 redcon 的连接管理，确保 OnClose 总是被调用

### 4. RDB goroutine 清理不完善 ⚠️ 中等

**问题描述**：
- `RDB.Start()` 启动的 goroutine 在服务崩溃时可能不会被清理
- `ticker` 可能不会被停止

**影响**：
- 虽然服务崩溃时进程会退出，但正常关闭时应该确保清理

**当前状态**：
- `Stop()` 方法已经调用了 `ticker.Stop()` 和关闭 `stopCh`
- 但如果在 `Stop()` 调用前服务崩溃，goroutine 可能泄漏

**修复方案**：
- 当前实现已经比较完善
- 可以考虑添加 panic recover 来确保 goroutine 不会因为 panic 而泄漏

### 5. QPS 窗口重置逻辑问题 ⚠️ 轻微

**问题描述**：
- `CheckQPS()` 中，如果窗口过期会重置计数器
- 但如果长时间没有请求，窗口不会自动重置

**影响**：
- 不会导致内存泄漏
- 但可能导致 QPS 限制不准确

**修复方案**：
- 当前实现已经足够（在下次请求时重置）
- 如果需要更精确的控制，可以添加后台 goroutine 定期重置

### 6. 内存估算可能不准确 ⚠️ 轻微

**问题描述**：
- `EstimateMemory()` 使用固定开销 64 字节
- 实际 Go map 的开销可能更大

**影响**：
- 内存使用可能被低估
- 可能导致实际内存使用超过限制

**修复方案**：
- 使用更准确的内存估算
- 或者添加安全边距

## 修复优先级

1. **高优先级**：TTL 过期键清理（问题 1、2）
2. **中优先级**：connCtxs map 清理（问题 3）
3. **低优先级**：其他优化（问题 4、5、6）

## 建议的修复方案

### 方案 1：添加 TTL 清理 goroutine

在每个 `TenantStore` 中启动一个 goroutine，定期检查并清理过期键：

```go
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
    for key, ttl := range ts.ttl {
        // 检查是否过期（简化实现，实际需要记录设置时间）
        // 这里需要改进 TTL 存储方式
    }
}
```

### 方案 2：访问时检查 TTL

在访问键时检查是否过期：

```go
func (ts *TenantStore) isKeyExpired(key string) bool {
    ts.mu.RLock()
    defer ts.mu.RUnlock()
    
    if ttl, ok := ts.ttl[key]; ok {
        // 需要记录设置时间才能判断是否过期
        // 当前实现只有 duration，没有绝对时间
    }
    return false
}
```

**注意**：当前 TTL 存储方式有问题，只存储了 duration，没有存储设置时间，无法判断是否过期。

### 方案 3：改进 TTL 存储

将 TTL 存储改为存储过期时间（绝对时间）：

```go
ttl map[string]time.Time // 存储过期时间，而不是 duration
```

然后在 `cmdExpire` 中：
```go
if seconds > 0 {
    ts.ttl[key] = time.Now().Add(time.Duration(seconds) * time.Second)
} else {
    delete(ts.ttl, key)
}
```

## 总结

主要问题是 **TTL 过期键未清理**，这是最严重的内存泄漏风险。建议优先修复 TTL 相关的问题。
