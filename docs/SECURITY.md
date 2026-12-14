# QLite Redis 安全说明

## 1. 概述

本文档描述 QLite Redis 服务的安全防护措施，用于抵御常见攻击，保障服务可用性。

### 可选的浏览器和 AI 诊断入口

[诊断管理台](mcp-diagnostics.md)只接受组织 OIDC 登录。管理员按组管理集群，预登记的 AI 客户端经单独确认后仅可读取一个集群的摘要。浏览器会话、MCP 授权、节点采样凭据与旧控制凭据各自独立。仅向管理网络开放同机代理的 HTTPS 入口，保留外部 Host，关闭认证头、Cookie、查询串与正文日志。节点采样路径必须单独限制在采集网络。旧控制 API 不能随管理页面一起公开。

MCP 诊断事件流使用 `Cache-Control: no-store, no-transform`。代理应保持事件流直通，禁止缓存和自动重试，确保撤销生效后不会重放旧结果。

关闭集群访问可以撤销该集群全部授权。若身份源停用账号且没有主动通知，已有服务端会话最长仍可使用 15 分钟。紧急情况下，应由其他管理员立即关闭相关集群访问并限制代理入口。已传给外部客户端的数据无法通过撤销收回。

## 2. Redis 协议层防护

### 2.1 AUTH 暴力破解防护

| 项目 | 默认值 | 环境变量 |
|------|-----|----------|
| 失败阈值 | 100 次/分钟 | `AUTH_MAX_FAILURES` |
| 锁定时长 | 60 秒 | `AUTH_LOCKOUT_SECONDS` |
| 超限返回 | `ERR too many authentication failures, try again later` | - |

同一 IP 在 1 分钟内 AUTH 失败达到阈值后，该 IP 将被锁定，期间所有 AUTH 请求直接拒绝。

> 阈值按**来源 IP** 统计。生产环境客户端常集中在少量应用服务器，或整体位于
> NAT / 负载均衡之后，默认值因此放得较宽——过严会让一个配错密码的客户端
> 连累同出口 IP 的所有业务。直接暴露公网的部署应调低。

### 2.2 单 IP 连接数限制

| 项目 | 默认值 | 环境变量 |
|------|-----|----------|
| 单 IP 最大连接数 | 10000 | `MAX_CONN_PER_IP` |
| 超限行为 | 新连接被拒绝（无错误信息，连接直接关闭） | - |

防止单 IP 耗尽连接资源（连接耗尽型 DDoS）。

### 2.3 未认证命令限速

| 项目 | 默认值 | 环境变量 |
|------|-----|----------|
| 限速对象 | AUTH（始终）、未认证连接的 PING / QUIT / SELECT | - |
| 每 IP 每秒上限 | 1000 次 | `UNAUTH_CMD_PER_SEC` |
| 超限返回 | `ERR rate limit exceeded` | - |

防止攻击者通过大量 PING/AUTH 洪水消耗 CPU。

**已认证连接的 PING / SELECT 不计入此限速**，改由租户自身的 QPS 配额约束：
连接池心跳的频率由客户端数量决定，用每 IP 阈值卡它会误伤正常业务。
AUTH 无论连接状态如何都参与限速，它是唯一可被用于猜测密码的命令。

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

## 5. 阈值配置

Redis 协议层的四项阈值可通过环境变量在启动时覆盖，留空则使用默认值：

| 环境变量 | 默认值 | 说明 |
|----------|--------|------|
| `MAX_CONN_PER_IP` | 10000 | 单 IP 最大连接数 |
| `UNAUTH_CMD_PER_SEC` | 1000 | 未认证命令每 IP 每秒上限 |
| `AUTH_MAX_FAILURES` | 100 | AUTH 连续失败多少次后锁定该 IP |
| `AUTH_LOCKOUT_SECONDS` | 60 | AUTH 锁定时长（秒） |

以下仍为代码内常量：

| 常量 | 位置 | 默认值 |
|------|------|--------|
| apiRequestsPerMinute | internal/api/ratelimit.go | 120 |
| maxRequestBodyBytes | internal/api/server.go | 1MB |
