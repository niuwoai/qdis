# QLite Redis 安全说明

## 1. 概述

本文档描述 QLite Redis 服务的安全防护措施，用于抵御常见攻击，保障服务可用性。

## 2. Redis 协议层防护

### 2.1 AUTH 暴力破解防护

| 项目 | 值 |
|------|-----|
| 失败阈值 | 5 次/分钟 |
| 锁定时长 | 5 分钟 |
| 超限返回 | `ERR too many authentication failures, try again later` |

同一 IP 在 1 分钟内 AUTH 失败 5 次后，该 IP 将被锁定 5 分钟，期间所有 AUTH 请求直接拒绝。

### 2.2 单 IP 连接数限制

| 项目 | 值 |
|------|-----|
| 单 IP 最大连接数 | 50 |
| 超限行为 | 新连接被拒绝（无错误信息，连接直接关闭） |

防止单 IP 耗尽连接资源（连接耗尽型 DDoS）。

### 2.3 未认证命令限速

| 项目 | 值 |
|------|-----|
| 限速对象 | PING、AUTH、QUIT（未认证前可调用的命令） |
| 每 IP 每秒上限 | 20 次 |
| 超限返回 | `ERR rate limit exceeded` |

防止攻击者通过大量 PING/AUTH 洪水消耗 CPU。

### 2.4 已认证流量限制

已认证租户受 QPS/TPS 配额限制，详见 [FREE-TIER-LIMITS.md](FREE-TIER-LIMITS.md)。

## 3. REST API 防护

### 3.1 认证

- **CONTROL_TOKEN 必填**：未配置时，所有需认证接口返回 `503`，错误信息 `CONTROL_TOKEN not configured`
- 支持 `Authorization: Bearer <token>` 或 `X-API-Key: <token>`

### 3.2 按 IP 限速

| 项目 | 值 |
|------|-----|
| 每 IP 每分钟请求数 | 120 |
| 超限返回 | `429 Too Many Requests`，`{"error":"rate limit exceeded"}` |

健康检查 `/api/v1/health` 同样计入限速。

### 3.3 请求体大小限制

| 项目 | 值 |
|------|-----|
| POST/PATCH 最大 body | 1 MB |
| 超限行为 | 请求被拒绝 |

防止超大 JSON 导致内存耗尽。

## 4. 部署建议

### 4.1 网络层

- **Redis 端口**：仅允许可信客户端访问，或通过防火墙/VPC 限制
- **REST API 端口**：建议仅监听内网（如 `127.0.0.1`），或通过反向代理 + 认证对外暴露

### 4.2 配置

- 必须设置 `CONTROL_TOKEN`，且使用强随机值
- 生产环境建议使用环境变量或密钥管理

### 4.3 反向代理

若 REST API 置于 Nginx/HAProxy 等反向代理后：

- 限速层会读取 `X-Forwarded-For`、`X-Real-IP` 获取客户端 IP
- 可考虑在代理层增加额外限速或 DDoS 防护

## 5. 常量说明（可扩展）

当前安全相关常量定义在代码中：

| 常量 | 位置 | 默认值 |
|------|------|--------|
| MaxConnPerIP | internal/redis/security.go | 50 |
| AuthMaxFailures | internal/redis/security.go | 5 |
| AuthLockoutDuration | internal/redis/security.go | 5m |
| UnauthCmdPerSec | internal/redis/security.go | 100 |
| apiRequestsPerMinute | internal/api/ratelimit.go | 120 |
| maxRequestBodyBytes | internal/api/server.go | 1MB |

后续可通过环境变量或配置文件支持动态调整。
