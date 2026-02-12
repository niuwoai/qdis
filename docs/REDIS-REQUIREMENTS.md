# QLite 多租户 Redis 需求文档

## 1. 概述

### 1.1 目标

为 QLite 平台提供多租户 Redis 服务，与现有 MySQL 服务形成互补。用户可创建 Redis 实例，获得独立的内存配额、QPS 限制，并通过标准 Redis 协议连接使用。

### 1.2 核心特性

- **多租户隔离**：每个 Redis 实例（tenant）独立 keyspace，互不干扰
- **资源限制**：逐实例内存上限、QPS 限制
- **控制 API**：REST API 供主站进行实例创建、删除、配额调整等
- **持久化**：RDB 风格快照，支持进程重启后恢复
- **RESP 协议**：基于 miniredis，兼容标准 Redis 客户端

### 1.3 不包含（本阶段）

- 主从复制
- AOF 持久化
- 集群 / 分片
- Pub/Sub
- Lua 脚本（EVAL）
- 事务（MULTI/EXEC）
- Stream

---

## 2. 架构设计

### 2.1 部署模式

```
┌─────────────────────────────────────────────────────────────────┐
│  QLite 主站 (Gin)                                                │
│  - 用户认证、实例管理、Dashboard                                   │
│  - 通过 REST API 调用 qlite-redis 的控制接口                       │
└───────────────────────────────┬─────────────────────────────────┘
                                │ HTTP (内部 / localhost)
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│  qlite-redis 服务 (独立进程)                                       │
│  - Redis 协议端口 (如 16379) ── 用户 redis-cli / go-redis 直连     │
│  - REST 控制端口 (如 16380) ── 主站调用                            │
│  - 持久化：RDB 快照存储                                            │
└─────────────────────────────────────────────────────────────────┘
```

**重要**：qlite-redis 与主站进程分离，主站重启、升级不影响 Redis 数据。

### 2.2 数据流

```
用户客户端 (redis-cli) ──TCP:16379──► qlite-redis ──► TenantStore (按 instance_id 路由)
                                                         │
                                                         ▼
                                                    RDB 持久化
```

---

## 3. 租户模型

### 3.1 概念

| 概念 | 说明 |
|------|------|
| 租户 (Tenant) | 对应一个 Redis 实例，即 `qlite_redis_xxx` |
| instance_id | 实例唯一标识，由主站分配，格式同 MySQL：`qlite_u_xxxx` |
| 认证 | 连接时 AUTH username password，username 即 instance_id |

### 3.2 租户存储结构

每个租户独立存储，等价于 miniredis 的 `RedisDB`：

```go
type TenantStore struct {
    // 与 miniredis RedisDB 相同
    keys         map[string]string
    stringKeys   map[string]string
    hashKeys     map[string]map[string]string
    listKeys     map[string][]string
    setKeys      map[string]map[string]struct{}
    sortedsetKeys map[string]sortedSet
    ttl          map[string]time.Duration
    // 多租户扩展
    instanceID   string
    usedBytes    int64
    memoryLimit  int64
    qpsLimit    int
    qpsCounter  int
    qpsWindow   time.Time
}
```

### 3.3 认证流程

1. 用户连接时发送 `AUTH <username> <password>`
2. username 映射为 instance_id
3. 校验 password 与主站下发的凭证一致
4. 连接绑定到该 instance_id 的 TenantStore
5. 后续所有命令在该实例的 keyspace 内执行

---

## 4. REST 控制 API

### 4.1 认证

- 控制 API 使用 `Authorization: Bearer <token>` 或 `X-API-Key: <key>`
- 仅主站持有 token，禁止外部直接访问

### 4.2 接口列表

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/v1/tenants` | 创建租户 |
| DELETE | `/api/v1/tenants/:instance_id` | 删除租户 |
| GET | `/api/v1/tenants/:instance_id` | 查询租户信息 |
| PATCH | `/api/v1/tenants/:instance_id` | 更新租户配额 |
| GET | `/api/v1/tenants/:instance_id/stats` | 获取用量统计 |
| POST | `/api/v1/tenants/:instance_id/flush` | 清空该实例数据（可选） |
| GET | `/api/v1/health` | 健康检查 |

### 4.3 接口详细说明

#### 4.3.1 创建租户

**POST** `/api/v1/tenants`

**Request Body:**
```json
{
  "instance_id": "qlite_u_a1b2",
  "password": "plaintext_password",
  "memory_limit_bytes": 52428800,
  "qps_limit": 1000
}
```

**Response:**
```json
{
  "instance_id": "qlite_u_a1b2",
  "memory_limit_bytes": 52428800,
  "qps_limit": 1000,
  "status": "active"
}
```

**错误：**
- `409 Conflict`: instance_id 已存在
- `400 Bad Request`: 参数无效

#### 4.3.2 删除租户

**DELETE** `/api/v1/tenants/:instance_id`

**Response:** `204 No Content`

**错误：**
- `404 Not Found`: 实例不存在

**副作用：** 删除该实例所有 keys，触发 RDB 持久化更新

#### 4.3.3 查询租户

**GET** `/api/v1/tenants/:instance_id`

**Response:**
```json
{
  "instance_id": "qlite_u_a1b2",
  "memory_limit_bytes": 52428800,
  "qps_limit": 1000,
  "status": "active",
  "created_at": "2025-02-13T10:00:00Z"
}
```

#### 4.3.4 更新租户配额

**PATCH** `/api/v1/tenants/:instance_id`

**Request Body:**
```json
{
  "memory_limit_bytes": 104857600,
  "qps_limit": 5000,
  "password": "new_password"
}
```

任意字段可选，仅更新提供的字段。

**Response:** 同查询租户

**错误：**
- `400 Bad Request`: 若 memory_limit_bytes 小于当前已用内存

#### 4.3.5 用量统计

**GET** `/api/v1/tenants/:instance_id/stats`

**Response:**
```json
{
  "instance_id": "qlite_u_a1b2",
  "used_bytes": 12345678,
  "memory_limit_bytes": 52428800,
  "key_count": 42,
  "qps_limit": 1000
}
```

#### 4.3.6 健康检查

**GET** `/api/v1/health`

**Response:**
```json
{
  "status": "ok",
  "redis_port": 16379,
  "tenant_count": 15
}
```

---

## 5. 持久化

### 5.1 策略

采用 **RDB 风格快照**：

- 定期将内存 dump 到文件，例如 `dump.rdb`
- 进程启动时从该文件加载

### 5.2 存储格式

- 使用 JSON 或 gob 序列化，便于调试和扩展
- 每个租户独立序列化，便于按租户增量恢复（可选优化）

**建议结构：**
```json
{
  "version": 1,
  "dumped_at": "2025-02-13T10:00:00Z",
  "tenants": {
    "qlite_u_a1b2": {
      "keys": {...},
      "stringKeys": {...},
      "hashKeys": {...},
      "listKeys": {...},
      "setKeys": {...},
      "sortedsetKeys": {...},
      "ttl": {...}
    }
  }
}
```

### 5.3 触发时机

| 触发条件 | 行为 |
|----------|------|
| 定时器 | 每 N 分钟（如 5）写一次快照 |
| 删除租户 | 立即更新快照 |
| 收到 SIGTERM | 优雅退出前写一次快照 |
| 启动 | 若存在快照文件则加载 |

### 5.4 配置项

```yaml
persistence:
  enabled: true
  path: /data/qlite-redis/dump.rdb
  interval_minutes: 5
```

---

## 6. 支持的命令（基于 miniredis）

### 6.1 必须支持

| 类别 | 命令 |
|------|------|
| 连接 | PING, AUTH, QUIT |
| 字符串 | GET, SET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET |
| 键 | EXISTS, EXPIRE, TTL, PTTL, KEYS, SCAN, TYPE |
| 哈希 | HGET, HSET, HGETALL, HDEL, HINCRBY |
| 列表 | LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN |
| 集合 | SADD, SREM, SMEMBERS, SISMEMBER |
| 有序集合 | ZADD, ZRANGE, ZREM, ZCARD |
| 服务器 | INFO, DBSIZE |

### 6.2 可选支持（Phase 2）

- EXPIREAT, PEXPIRE
- 更多 Hash/List/Set/ZSet 命令

### 6.3 明确不支持

- EVAL, EVALSHA, SCRIPT
- PUBSUB, SUBSCRIBE, PUBLISH
- MULTI, EXEC, DISCARD, WATCH
- SELECT（单租户不需要多 DB）
- SAVE, BGSAVE（由服务内部持久化）

---

## 7. 资源限制

### 7.1 内存限制

- 写命令前检查：`usedBytes + delta <= memoryLimitBytes`
- 超限返回：`ERR memory limit exceeded`
- 估算：`len(key) + len(value) + 固定开销`，对 hash/list/set 等按成员累加

### 7.2 QPS 限制

- 滑动窗口：每秒允许 N 个命令
- 超限返回：`ERR rate limit exceeded`

### 7.3 默认配额（与 MySQL 对齐）

| 套餐 | 内存 | QPS |
|------|------|-----|
| Free | 50MB | 1000 |
| Pro | 256MB | 5000 |

---

## 8. 主站集成

### 8.1 主站侧

- 新增 `RedisInstance` 模型（类似 MySQLInstance）
- 用户创建 Redis 实例时，主站调用 qlite-redis 的 `POST /api/v1/tenants`
- 用户删除实例时，主站调用 `DELETE /api/v1/tenants/:instance_id`
- 用户升级 Pro 时，主站调用 `PATCH` 更新配额

### 8.2 数据模型（主站）

```go
type RedisInstance struct {
    ID                uint
    UserID            uint
    InstanceName      string   // qlite_u_xxxx
    PasswordEncrypted string
    Status            InstanceStatus
    MemoryLimitBytes  int64
    QPSLimit          int
    BackendHost       string   // 公开连接地址
    BackendPort       int      // 如 16379
    CreatedAt         time.Time
    UpdatedAt         time.Time
}
```

### 8.3 连接信息

用户连接时：

- Host: `redis.qlite.cloud`（或同 MySQL 的域名）
- Port: `16379`（共享）或 Pro 独立端口
- 认证：`AUTH qlite_u_xxxx <password>`

---

## 9. 配置

### 9.1 环境变量

| 变量 | 说明 | 默认 |
|------|------|------|
| REDIS_LISTEN_ADDR | Redis 协议监听地址 | :16379 |
| CONTROL_LISTEN_ADDR | REST 控制 API 监听地址 | 127.0.0.1:16380 |
| CONTROL_TOKEN | 控制 API 认证 token | - |
| PERSISTENCE_PATH | RDB 快照路径 | ./dump.rdb |
| PERSISTENCE_INTERVAL | 快照间隔（分钟） | 5 |

### 9.2 与主站通信

主站调用控制 API 时需携带：

```
Authorization: Bearer <CONTROL_TOKEN>
```

或 `X-API-Key: <CONTROL_TOKEN>`

---

## 10. 实现顺序

### Phase 1

1. 基于 miniredis 搭建多租户骨架
2. 实现 AUTH 与租户路由
3. 实现 REST 控制 API（创建、删除、查询）
4. 实现内存与 QPS 限制
5. 实现 RDB 持久化（dump + load）

### Phase 2

1. 主站集成（RedisInstance、Dashboard、API）
2. 支持 PATCH 更新配额
3. 支持 flush 等可选接口

### Phase 3

1. Pro 独立端口（可选）
2. 命令扩展与性能优化

---

## 11. 依赖

- `github.com/alicebob/miniredis/v2` - 核心 Redis 实现
- 标准库：`net/http`, `encoding/json`

---

## 12. 附录

### A. 错误码约定

| 错误 | Redis 协议 | REST API |
|------|------------|----------|
| 内存超限 | ERR memory limit exceeded | 400 |
| QPS 超限 | ERR rate limit exceeded | 429 |
| 认证失败 | ERR invalid password | 401 |
| 实例不存在 | - | 404 |

### B. 版本

- 文档版本：1.0
- 更新日期：2025-02-13
