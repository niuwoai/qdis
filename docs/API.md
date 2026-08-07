# QLite Redis REST API 文档

## 1. 概述

- **Base URL**：`http://<host>:16380`（默认控制端口 16380）
- **Content-Type**：`application/json`
- **请求体限制**：POST/PATCH 最大 1MB
- **全局限速**：每 IP 每分钟 120 次请求

## 1.1 单机持久化

- RDB：通过 `PERSISTENCE_PATH` 与 `PERSISTENCE_INTERVAL` 配置定期快照。
- AOF：可通过 `AOF_ENABLED=true` 开启 append-only log。
- AOF 配置：
  - `AOF_PATH`：AOF 文件路径，默认 `./appendonly.aof`
  - `AOF_FSYNC`：`always`、`everysec`、`no`，默认 `everysec`
- 启动恢复顺序：先加载 RDB，再回放 AOF。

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

**唯一无需认证的接口。**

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

**请求体**（所有字段可选，仅传需更新的字段）

| 字段 | 类型 | 说明 |
|------|------|------|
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
| instance_id | string | 否 | 若指定，则仅返回该租户的内存占用与当前 QPS |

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
| process_mem_bytes | 进程总内存（RSS） |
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

在 AOF 开启时，将当前内存状态写入 RDB 基线快照，然后清空 AOF 增量日志。
自 1.17.0 起 rewrite 不再全程阻塞写命令：dump 期间数据写照常执行，快照
之后的增量按租户分流保留到新日志纪元；全局阻塞窗口缩小到单租户快照拷贝
与一次文件截断。rewrite 期间的租户创建/删除/修改会排队至 rewrite 结束。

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
