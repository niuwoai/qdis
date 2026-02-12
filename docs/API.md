# QLite Redis REST API 文档

## 1. 概述

- **Base URL**：`http://<host>:16380`（默认控制端口 16380）
- **Content-Type**：`application/json`
- **请求体限制**：POST/PATCH 最大 1MB
- **全局限速**：每 IP 每分钟 120 次请求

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

### 3.6 获取租户统计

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
