# QLite Redis REST API 文档

## 1. 概述

- **Base URL**：`http://<host>:16380`（默认控制端口 16380）
- **Content-Type**：`application/json`
- POST、PATCH 和 PUT 的请求体上限为 1 MiB。
- 业务控制接口每 IP 每分钟最多 120 次请求。存活和就绪探针独立于业务限速。
- `X-QLite-Version` 返回当前服务版本。本文对应 `1.18.0-rc1`。

### 可选诊断入口

从 1.18.0-rc1 起，同一 HTTP 监听可挂载以下独立路由。未配置的路由返回 404。仅通过同机 HTTPS 代理开放需要的路径，详见[接入及回滚](mcp-diagnostics.md)。

| 入口 | 身份和用途 |
|---|---|
| `GET /admin/`、`/admin/login`、`/admin/callback` | 内嵌页面和组织 OIDC 登录。身份源回调只用于浏览器会话 |
| `GET /admin/api/session`、`/admin/api/preview`、`/admin/api/grants` | 浏览器会话。后两项要求 `cluster` 查询参数 |
| `POST /admin/api/access`、`/admin/api/consent`、`/admin/api/revoke`、`/admin/api/logout` | 浏览器会话、同源 Origin、JSON 请求和 `X-CSRF-Token` |
| `GET /.well-known/oauth-protected-resource/mcp`、`GET /.well-known/oauth-authorization-server` | MCP 客户端发现资源和授权服务器 |
| `GET /oauth/authorize`、`POST /oauth/token` | 预登记公共客户端、授权码与 PKCE S256。换码请求使用表单编码 |
| `POST /mcp` | 单集群只读授权及 Streamable HTTP。无有效授权返回 401，已授权的独立 GET 流返回 405 |
| `GET /internal/diagnostics/sample` | 仅供内网聚合器使用的独立节点 Bearer 身份 |

下文的共享控制令牌、1 MiB 请求上限和限流规则只适用于 `/api/v1/` 控制 API。管理台与 MCP 的请求体上限为 32 KiB。调用工具时，客户端用 POST 提交 JSON 并在 `Accept` 中同时声明 `application/json` 和 `text/event-stream`。工具结果通过 SSE 返回，反向代理应禁用缓冲、缓存和自动重试。

## 1.1 单机持久化

- RDB：通过 `PERSISTENCE_PATH` 与 `PERSISTENCE_INTERVAL` 配置定期快照。
- AOF：可通过 `AOF_ENABLED=true` 开启 append-only log。
- AOF 配置：
  - `AOF_PATH`：AOF 文件路径，默认 `./appendonly.aof`
  - `AOF_FSYNC`：`always`、`everysec`、`no`，默认 `everysec`
- 启用 AOF 后停止周期快照。重写后，启动时先校验同代 RDB 和 AOF，再回放增量。旧版升级请参阅[灾备说明](DISASTER-RECOVERY.md)。
- 租户变更在副本上返回 403。启用 AOF 时，控制面追加失败返回 503。数据面同步持久化失败返回 `MISCONF`，写入结果可能未知，先核查状态再重试。

## 2. 认证

除健康检查外，所有接口均需认证。

### 2.1 认证方式

支持两种方式（任选其一）：

#### 方式一：Authorization Bearer

```http
Authorization: Bearer < CONTROL_TOKEN >
```

#### 方式二：X-API-Key

```http
X-API-Key: < CONTROL_TOKEN >
```

`CONTROL_TOKEN` 为服务启动时环境变量 `CONTROL_TOKEN` 配置的值。

### 2.2 认证失败响应

| 状态码 | 说明 |
|--------|------|
| 401 | 未提供或 token 错误 |
| 503 | 服务未配置 CONTROL_TOKEN |

响应体示例：

```json
{"error":"unauthorized"}
```

### 2.3 限速响应

超限时返回 `429 Too Many Requests`：

```json
{"error":"rate limit exceeded"}
```

---

## 3. API 列表

### 3.1 健康检查

`GET /api/v1/live` 检查控制进程是否响应，成功返回 200 和 `{"status":"ok"}`。启动和存活探针使用此接口。

`GET /api/v1/health` 检查就绪。服务停止中、磁盘 KV 故障、主库 AOF 故障、从库未同步或断链时返回 503 和 `{"error":"not ready"}`。两个探针均免认证。

| 项目 | 值 |
|------|-----|
| 方法 | GET |
| 路径 | `/api/v1/health` |
| 认证 | 否 |

**响应 200**

```json
{
  "status": "ok",
  "redis_port": ":16379",
  "tenant_count": 0
}
```

---

### 3.2 创建租户

| 项目 | 值 |
|------|-----|
| 方法 | POST |
| 路径 | `/api/v1/tenants` |
| 认证 | 是 |

**请求体**

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| instance_id | string | 是 | 实例唯一标识，如 `qlite_u_xxx` |
| password | string | 是 | Redis 连接密码 |
| memory_limit_bytes | int64 | 否 | 内存配额（字节），默认 67108864（64MB） |
| qps_limit | int | 否 | QPS 限制，默认 500 |
| tps_limit | int | 否 | TPS 限制，默认 100 |

**请求示例**

```json
{
  "instance_id": "qlite_u_a1b2",
  "password": "mypassword",
  "memory_limit_bytes": 67108864,
  "qps_limit": 500,
  "tps_limit": 100
}
```

**响应 200**

```json
{
  "instance_id": "qlite_u_a1b2",
  "memory_limit_bytes": 67108864,
  "qps_limit": 500,
  "tps_limit": 100,
  "status": "active",
  "created_at": "2025-02-13T10:00:00Z"
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 400 | 缺少 instance_id 或 password；请求体非法 |
| 409 | instance_id 已存在 |
| 500 | 服务内部错误 |

---

### 3.3 查询租户

| 项目 | 值 |
|------|-----|
| 方法 | GET |
| 路径 | `/api/v1/tenants/{instance_id}` |
| 认证 | 是 |

**路径参数**

| 参数 | 说明 |
|------|------|
| instance_id | 实例 ID |

**响应 200**

```json
{
  "instance_id": "qlite_u_a1b2",
  "memory_limit_bytes": 67108864,
  "qps_limit": 500,
  "tps_limit": 100,
  "status": "active",
  "created_at": "2025-02-13T10:00:00Z"
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 400 | 缺少 instance_id |
| 404 | 租户不存在 |
| 500 | 服务内部错误 |

---

### 3.4 更新租户

| 项目 | 值 |
|------|-----|
| 方法 | PATCH |
| 路径 | `/api/v1/tenants/{instance_id}` |
| 认证 | 是 |

**路径参数**

| 参数 | 说明 |
|------|------|
| instance_id | 实例 ID |

创建、查询、更新租户和查询租户统计均返回 `config_version`。建议更新时携带上次读取的版本，若已变化则返回 409，此时应重新读取并核对变更。省略版本仍允许更新。实例重启、重建、切换或重新加载后请重新读取版本。

**请求体**（至少提供一个要更新的字段。未知字段、无效值或尾随 JSON 返回 400。校验失败不写日志且不修改任何字段，日志追加失败返回 503。）

| 字段 | 类型 | 说明 |
|------|------|------|
| config_version | string | 可选，前一次读取的配置版本 |
| maxmemory_policy | string | 淘汰策略，空字符串恢复为 noeviction |
| memory_limit_bytes | int64 | 内存配额，不能小于当前已使用量 |
| qps_limit | int | QPS 限制 |
| tps_limit | int | TPS 限制 |
| password | string | 新密码 |

**请求示例**

```json
{
  "memory_limit_bytes": 134217728,
  "qps_limit": 1000,
  "tps_limit": 200,
  "password": "newpassword"
}
```

**响应 200**

```json
{
  "instance_id": "qlite_u_a1b2",
  "memory_limit_bytes": 134217728,
  "qps_limit": 1000,
  "tps_limit": 200,
  "status": "active",
  "created_at": "2025-02-13T10:00:00Z"
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 400 | 请求体非法；memory_limit_bytes 小于已使用量 |
| 404 | 租户不存在 |
| 500 | 服务内部错误 |

---

### 3.5 删除租户

| 项目 | 值 |
|------|-----|
| 方法 | DELETE |
| 路径 | `/api/v1/tenants/{instance_id}` |
| 认证 | 是 |

**路径参数**

| 参数 | 说明 |
|------|------|
| instance_id | 实例 ID |

**响应 204**

无响应体。

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 400 | 缺少 instance_id |
| 404 | 租户不存在 |
| 500 | 服务内部错误 |

---

### 3.6 状态接口

| 项目 | 值 |
|------|-----|
| 方法 | GET |
| 路径 | `/api/v1/status` |
| 认证 | 是 |

**查询参数**

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| instance_id | string | 否 | 若指定，则返回租户配额、用量、当前 QPS、连接数与请求统计 |

**无 instance_id 时响应 200（全局状态）**

```json
{
  "dump_file_bytes": 1024,
  "tenant_used_bytes": 2048,
  "process_mem_bytes": 16777216,
  "go_heap_bytes": 8388608,
  "disk_free_bytes": 107374182400,
  "disk_total_bytes": 214748364800,
  "load_avg_1": 0.5,
  "load_avg_5": 0.4,
  "load_avg_15": 0.3,
  "total_qps": 42
}
```

| 字段 | 说明 |
|------|------|
| dump_file_bytes | 持久化文件（dump.rdb）大小字节 |
| tenant_used_bytes | 所有租户内存占用总和 |
| process_mem_bytes / process_rss_bytes | 当前 RSS，结合 process_rss_known 判断是否可用 |
| process_peak_rss_bytes | 历史峰值 RSS，结合 process_peak_rss_known 使用 |
| tenant_estimated_bytes / tenant_used_bytes | 各租户配额账面估算之和，不反映进程总内存 |
| pebble_block_cache_bytes | Pebble 块缓存使用量 |
| container_memory_usage_bytes / container_memory_limit_bytes | Linux 内存控制组用量与上限，分别检查 usage_known、limit_known 后缀的字段。limit_unlimited 为真表示未设上限 |
| filesystems | rdb、aof、disk_kv 按各自路径报告 total_bytes、free_bytes、total_inodes、free_inodes。known 与 inodes_known 分别表示采集成功。from_ancestor 表示使用已有父目录，同一文件系统的空间不能累加 |
| go_heap_bytes | Go 堆内存 |
| disk_free_bytes | 主机磁盘剩余空间 |
| disk_total_bytes | 主机磁盘总空间 |
| load_avg_1/5/15 | CPU 1/5/15 分钟负载 |
| total_qps | 当前总 QPS |

**带 instance_id 时响应 200（指定租户）**

```json
{
  "instance_id": "qlite_u_a1b2",
  "used_bytes": 1024,
  "memory_limit_bytes": 67108864,
  "current_qps": 10,
  "qps_limit": 500
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 404 | instance_id 指定的租户不存在 |
| 500 | 服务内部错误 |

---

全局和租户状态均含 `requests`。`received` 按外部命令累计，`succeeded`、`failed`、`rate_limited` 分别统计正常回复、失败和限流拒绝，三类互斥。Stream 阻塞读超时返回空结果计入成功，等待中因断连取消计入失败。取消时还未分派的流水线命令不执行、不计数。在途请求尚未归入结果。`EXEC` 按顶层回复计一次，队列中的请求各计一次，脚本内部调用与回放不计。认证前收到的请求仅计入全局。`total_qps` 和 `current_qps` 是当前秒收到的命令数，包含心跳与拒绝请求。稳定速率请用累计值的增量除以采样间隔。租户统计和租户状态中的 `connected_clients` 只统计已认证到该租户的连接。

### 3.7 获取租户统计

| 项目 | 值 |
|------|-----|
| 方法 | GET |
| 路径 | `/api/v1/tenants/{instance_id}/stats` |
| 认证 | 是 |

**路径参数**

| 参数 | 说明 |
|------|------|
| instance_id | 实例 ID |

**响应 200**

```json
{
  "instance_id": "qlite_u_a1b2",
  "used_bytes": 1024,
  "memory_limit_bytes": 67108864,
  "key_count": 10,
  "qps_limit": 500,
  "tps_limit": 100
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 404 | 租户不存在 |
| 500 | 服务内部错误 |

---

### 3.8 导出 RDB 快照

| 项目 | 值 |
|------|-----|
| 方法 | GET |
| 路径 | `/api/v1/rdb/export` |
| 认证 | 是 |

导出当前 `dump.rdb` 快照文件。若主快照不存在但存在 `.bak` 备份，则导出备份文件，并在响应头中标记。

**响应 200**

响应体为二进制快照内容。

| 响应头 | 说明 |
|--------|------|
| Content-Type | `application/octet-stream` |
| Content-Disposition | 附件文件名 |
| X-RDB-Size-Bytes | 导出文件大小 |
| X-RDB-Backup | 为 `true` 时表示导出的是 `.bak` 备份 |

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 404 | 快照文件不存在 |
| 500 | 服务内部错误 |

---

### 3.9 压缩 AOF 日志

| 项目 | 值 |
|------|-----|
| 方法 | POST |
| 路径 | `/api/v1/aof/rewrite` |
| 认证 | 是 |

在 AOF 开启时，将历史前缀折叠为 RDB 基线快照，保留重写期间新增的日志。新 AOF 首行是 320 字节的世代元数据，重写成功后即使没有新写入，`aof_bytes` 也不会归零。
自 1.17.0 起 rewrite 不再全程阻塞写命令：历史前缀在隔离环境中离线折叠，
在线写入照常追加；仅「固化边界」与「原子切换双文件」两个短窗口持有全局
写锁，切换以事务标记保证崩溃后 RDB/AOF 一致恢复。

**响应 200**

```json
{"status":"ok"}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 503 | AOF 未开启 |
| 409 | 已有一次 rewrite 在执行 |
| 500 | rewrite 失败 |

---

### 3.10 AOF 运行时配置

| 项目 | 值 |
|------|-----|
| 方法 | GET / PUT |
| 路径 | `/api/v1/aof/config` |
| 认证 | 是 |

查询与运行时调整自动 rewrite 阈值，无需重启进程。压测或大批量导入前可将
`auto_rewrite_bytes` 设为 `0` 关闭自动 rewrite，完成后恢复原值并手动执行
一次 `POST /api/v1/aof/rewrite` 收敛磁盘占用。该调整只在进程内生效，重启
后回到环境变量 `AOF_AUTO_REWRITE_BYTES` 的值。

**PUT 请求体**

```json
{"auto_rewrite_bytes": 0}
```

**响应 200**（GET 与 PUT 相同）

```json
{
  "auto_rewrite_bytes": 67108864,
  "rewrite_running": false,
  "last_rewrite_at": "2026-08-07T14:40:09+08:00",
  "aof_bytes": 1048576
}
```

**错误响应**

| 状态码 | 说明 |
|--------|------|
| 503 | AOF 未开启 |
| 400 | 请求体缺 `auto_rewrite_bytes` 或值为负 |

---

`last_rewrite_at` 仅表示最近一次成功完成时间。`last_rewrite_attempt_at` 和 `last_rewrite_failure_at` 分别记录最近尝试和失败时间。没有对应事件时省略时间字段。`last_rewrite_duration_ms` 是上次已结束尝试的耗时，`rewrite_failures` 在进程内累计。`aof_bytes` 含尚未写入文件的 `pending_bytes`，后者为零也不能证明已完成磁盘同步。

### 3.11 复制与人工提升

以下接口均需要控制面认证，路径前缀为 `/api/v1`。复制源要求主库存储健康且已启用 AOF。

| 方法和相对路径 | 用途 | 响应与约束 |
|---|---|---|
| `GET /replication/status` | 查看连接、角色和位点 | 主库返回 `role=master`、`aof_enabled`，开启日志时包含 `source_id`、`epoch`、`offset`。副本返回 `role=slave` 及 `replication` 对象 |
| `POST /replication/bootstrap` | 为副本获取同代起点 | 返回 `source_id`、`epoch`、`offset=0`、`redis_port`、`bound_snapshot=true`。首次生成基线可能耗时，冲突返回 409 |
| `GET /rdb/export?epoch=…` | 下载指定世代快照 | 仅返回主快照，禁止回退 `.bak`。无参数普通导出可能返回备份，单独下载不含 AOF 尾部 |
| `GET /replication/stream?epoch=…&offset=…` | 按字节续传 NDJSON | 位点必须在完整记录边界内。来源、世代或边界失效返回 409，存储不可用返回 503 |
| `POST /replication/promote` | 手动将副本提升为主库 | 成功返回 200 和 `{"role":"master"}`。非副本返回 400，未同步或并发提升返回 409，停止中或存储不可用返回 503，提升执行失败返回 500 并保持只读 |

副本状态包含 `linked`、`synchronized`、`source_id`、`epoch`、`offset`、`bootstraps`、`applied_total` 等。仅在来源与世代相同时比较字节位点，位点包含元数据行。已同步的副本失联后可能仍有 `synchronized=true`，此时就绪检查失败。人工接管前须隔离旧主并评估尚未复制的写入。操作顺序见[灾备说明](DISASTER-RECOVERY.md)。

`known_end` 表示副本最近已知的源日志边界，`known_lag_bytes` 为该边界与本地已应用位点之差，旧协议未知时为 null。数值为零只代表追平已知部分，实时差距还要对照同来源同世代的主库位点。`last_applied_at` 为本代最近业务记录的应用时间，`reconnects` 统计退避后的重试次数。

副本在快照和流请求中携带 `X-QLite-Replication-Source`。响应头 `X-QLite-Replication-Source`、`X-QLite-Replication-Epoch` 和 `X-QLite-Replication-End` 标识来源、世代和打开时的追赶边界。流结束时如收到尾字段 `X-QLite-Replication-Resync: 1`，需重新引导。普通中断从最后完整记录续传。

## 4. 调用示例

### 4.1 cURL

```bash
# 健康检查（无需认证）
curl http://localhost:16380/api/v1/health

# 创建租户
curl -X POST http://localhost:16380/api/v1/tenants \
  -H "Authorization: Bearer your-token" \
  -H "Content-Type: application/json" \
  -d '{"instance_id":"qlite_u_xxx","password":"secret"}'

# 使用 X-API-Key
curl http://localhost:16380/api/v1/tenants/qlite_u_xxx \
  -H "X-API-Key: your-token"

# 状态接口（全局）
curl http://localhost:16380/api/v1/status \
  -H "X-API-Key: your-token"

# 状态接口（指定租户）
curl "http://localhost:16380/api/v1/status?instance_id=qlite_u_xxx" \
  -H "X-API-Key: your-token"

# 导出 RDB 快照
curl http://localhost:16380/api/v1/rdb/export \
  -H "X-API-Key: your-token" \
  -o dump.rdb

# 压缩 AOF 日志
curl -X POST http://localhost:16380/api/v1/aof/rewrite \
  -H "X-API-Key: your-token"

# 查询 AOF 运行时配置
curl http://localhost:16380/api/v1/aof/config \
  -H "X-API-Key: your-token"

# 压测期临时关闭自动 rewrite（0 = 关闭；重启后恢复环境变量值）
curl -X PUT http://localhost:16380/api/v1/aof/config \
  -H "X-API-Key: your-token" \
  -H "Content-Type: application/json" \
  -d '{"auto_rewrite_bytes":0}'
```

### 4.2 连接 Redis

创建租户后，使用 `instance_id` 作为 AUTH 用户名连接 Redis：

```bash
redis-cli -h localhost -p 16379
> AUTH qlite_u_xxx secret
OK
> SET foo bar
OK
> GET foo
"bar"
```
