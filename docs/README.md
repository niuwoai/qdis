# QLite Redis 文档索引

本文档目录包含 QLite 多租户 Redis 服务的完整说明与设计文档。

## 文档列表

| 文档 | 说明 |
|------|------|
| [REDIS-REQUIREMENTS.md](REDIS-REQUIREMENTS.md) | 需求与架构设计总览 |
| [API.md](API.md) | REST API 完整文档（含认证说明） |
| [管理台与 MCP](mcp-diagnostics.md) | 双语管理台构建、OIDC、AI 只读授权、采集口径与回滚 |
| [FREE-TIER-LIMITS.md](FREE-TIER-LIMITS.md) | 免费套餐限制说明（64MB、500 QPS、100 TPS） |
| [FIX_PLAN.md](FIX_PLAN.md) | TTL 内存泄漏与持久化修复计划 |
| [MEMORY_LEAK_REVIEW.md](MEMORY_LEAK_REVIEW.md) | 内存泄漏与长期运行自检报告 |
| [SECURITY.md](SECURITY.md) | 安全防护说明（DDoS、暴力破解等） |
| [LOGGING.md](LOGGING.md) | 日志配置与收集说明 |
| [DISASTER-RECOVERY.md](DISASTER-RECOVERY.md) | 租户存储、RDB/AOF、灾难恢复与主从运维 |

## 快速参考

### 默认资源限制（免费套餐）

| 资源 | 限制值 |
|------|--------|
| 内存 | 64 MB |
| QPS | 500（总命令数/秒） |
| TPS | 100（写命令数/秒） |

### 核心端口

| 端口 | 用途 |
|------|------|
| 16379 | Redis 协议（redis-cli、客户端连接） |
| 16380 | REST 控制 API |

### REST API 端点

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | /api/v1/tenants | 创建租户 |
| DELETE | /api/v1/tenants/:id | 删除租户 |
| GET | /api/v1/tenants/:id | 查询租户 |
| PATCH | /api/v1/tenants/:id | 更新配额/密码 |
| GET | /api/v1/tenants/:id/stats | 租户统计 |
| GET | /api/v1/status | 状态（空间/内存/磁盘/CPU/QPS，可 ?instance_id=xxx） |
| GET | /api/v1/health | 健康检查 |

### 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| REDIS_LISTEN_ADDR | :16379 | Redis 监听地址 |
| CONTROL_LISTEN_ADDR | 127.0.0.1:16380 | REST API 监听地址 |
| CONTROL_TOKEN | - | API 认证 token |
| PERSISTENCE_PATH | ./dump.rdb | RDB 快照路径 |
| PERSISTENCE_INTERVAL | 5 | 快照间隔（分钟） |
