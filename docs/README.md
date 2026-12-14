# QLite Redis 文档索引

本文档目录包含 QLite 多租户 Redis 服务的完整说明与设计文档。

## 文档列表

| 文档 | 说明 |
|------|------|
| [ARCHITECTURE.md](../ARCHITECTURE.md) | 系统架构、并发锁顺序、存储恢复与复制边界 |
| [product-overview.md](product-overview.md) | 产品概览、1.18 兼容边界与优化重点 |
| [REDIS-REQUIREMENTS.md](REDIS-REQUIREMENTS.md) | 需求与架构设计总览 |
| [API.md](API.md) | REST API 完整文档（含认证说明与可选诊断路由） |
| [管理台与 MCP](mcp-diagnostics.md) | 双语管理台构建、OIDC、AI 只读授权、采集口径与回滚 |
| [design-system.md](design-system.md) | 管理工作台双语界面设计规范 |
| [screenshots/README.md](screenshots/README.md) | 管理工作台桌面/窄屏、登录与授权确认截图 |
| [DISASTER-RECOVERY.md](DISASTER-RECOVERY.md) | 租户存储、RDB/AOF、灾难恢复、离线升级与主从运维 |
| [qdis-migrate](../cmd/qdis-migrate/README.md) | 单库停写预检、迁入与逐键校验工具说明 |
| [SECURITY.md](SECURITY.md) | 安全防护说明（DDoS、暴力破解与管理面边界） |
| [LOGGING.md](LOGGING.md) | 日志配置与收集说明 |
| [FREE-TIER-LIMITS.md](FREE-TIER-LIMITS.md) | 免费套餐限制说明（64MB、500 QPS、100 TPS） |
| [FIX_PLAN.md](FIX_PLAN.md) | TTL 内存泄漏与持久化修复计划 |
| [MEMORY_LEAK_REVIEW.md](MEMORY_LEAK_REVIEW.md) | 内存泄漏与长期运行自检报告 |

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
| POST | /api/v1/tenants | 创建租户（默认 `disk_kv`，可选 `memory`） |
| DELETE | /api/v1/tenants/:id | 删除租户 |
| GET | /api/v1/tenants/:id | 查询租户与 `config_version` |
| PATCH | /api/v1/tenants/:id | 更新配额/策略/密码（支持 `config_version` 并发控制） |
| GET | /api/v1/tenants/:id/stats | 租户统计 |
| GET | /api/v1/status | 全局或单租户状态（RSS/容器内存/多路径磁盘与 inode/请求统计，可 `?instance_id=xxx`） |
| GET | /api/v1/rdb/export | 导出 RDB 快照（可 `?epoch=...` 精确校验世代） |
| POST | /api/v1/aof/rewrite | 触发非阻塞 AOF 重写 |
| GET / PUT | /api/v1/aof/config | 查询重写状态/指标与运行时调整自动重写阈值 |
| GET / POST | /api/v1/replication/* | 复制状态（`status`）、基线引导（`bootstrap`）、增量流（`stream`）与手动升主（`promote`） |
| GET | /api/v1/live | 进程存活探针（免认证） |
| GET | /api/v1/health | 就绪探针（免认证；存储故障、副本未追平或断链返回 503） |

可选诊断与管理台路由（`/admin/*`、`/oauth/*`、`/.well-known/oauth-*`、`/mcp`、`/internal/diagnostics/sample`）默认关闭且认证隔离，见 [API.md](API.md) 与 [mcp-diagnostics.md](mcp-diagnostics.md)。

### 常用环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| REDIS_LISTEN_ADDR | :16379 | Redis 监听地址 |
| CONTROL_LISTEN_ADDR | 127.0.0.1:16380 | REST API 监听地址 |
| CONTROL_TOKEN | - | 控制 API 认证 token |
| PERSISTENCE_PATH | ./dump.rdb | RDB 快照路径 |
| PERSISTENCE_INTERVAL | 5 | 快照间隔（分钟，开启 AOF 后自动停用） |
| DISK_KV_PATH | ./data/disk-kv | `disk_kv` 租户的 Pebble 数据目录 |
| AOF_ENABLED / AOF_PATH / AOF_FSYNC | false / ./appendonly.aof / everysec | AOF 增量持久化开关、路径与同步策略 |
| REPLICA_OF / MASTER_TOKEN | - / 同 CONTROL_TOKEN | 主从复制主节点地址与访问 token |
| GO_MEMORY_LIMIT_BYTES | 0（不设置） | Go 进程软内存上限 |
| QDIS_DIAGNOSTICS / QDIS_OIDC_CLIENT_SECRET | -（默认关闭） | 可选双语管理台、OIDC 与 MCP 诊断配置 |
| QDIS_SAMPLE_KEY / QDIS_SAMPLE_UPSTREAM | -（默认关闭） | 节点独立只读采样密钥与副本预期上游别名 |

完整环境变量表见仓库根目录 [README.md](../README.md)。
