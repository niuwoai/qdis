# QLite 多租户 Memcached 需求文档

## 1. 概述

### 1.1 目标

为 QLite 平台提供多租户 Memcached 服务，与现有 MySQL、Redis 服务形成互补。用户可创建 Memcached 实例，获得独立的内存配额、QPS 限制，并通过标准 Memcached 协议连接使用。

### 1.2 核心特性

- **多租户隔离**：每个 Memcached 实例（tenant）独立 keyspace，互不干扰
- **资源限制**：逐实例内存上限、QPS 限制
- **控制 API**：REST API 供主站进行实例创建、删除、配额调整等
- **持久化**：可选快照持久化，支持进程重启后恢复（扩展能力）
- **Memcached 协议**：兼容 ASCII 协议，支持主流 Memcached 客户端

### 1.3 不包含（本阶段）

- Binary Protocol
- SASL 认证（采用自定义认证方案，见 3.3）
- 集群 / 分片
- 多节点复制
- CAS（Compare-And-Swap）命令
- 统计类命令（stats slabs、stats items 等，可后续扩展）

---

## 2. 架构设计

### 2.1 部署模式

```
┌─────────────────────────────────────────────────────────────────┐
│  QLite 主站 (Gin)                                                │
│  - 用户认证、实例管理、Dashboard                                   │
│  - 通过 REST API 调用 qlite-memcached 的控制接口                   │
└───────────────────────────────┬─────────────────────────────────┘
                                │ HTTP (内部 / localhost)
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│  qlite-memcached 服务 (独立进程)                                   │
│  - Memcached 协议端口 (如 11211) ── 用户 telnet/memcached 客户端直连 │
│  - REST 控制端口 (如 11212) ── 主站调用                            │
│  - 持久化：可选快照存储                                            │
└─────────────────────────────────────────────────────────────────┘
```

**重要**：qlite-memcached 与主站进程分离，主站重启、升级不影响 Memcached 数据。

### 2.2 数据流

```
用户客户端 (memcached client) ──TCP:11211──► qlite-memcached ──► TenantStore (按 instance_id 路由)
                                                                    │
                                                                    ▼
                                                            可选快照持久化
```

---

## 3. 租户模型

### 3.1 概念

| 概念 | 说明 |
|------|------|
| 租户 (Tenant) | 对应一个 Memcached 实例，即 `qlite_memcached_xxx` |
| instance_id | 实例唯一标识，由主站分配，格式同 MySQL：`qlite_u_xxxx` |
| 认证 | 连接时发送 `auth <instance_id> <password>`（自定义命令），或通过首包握手标识 |

### 3.2 租户存储结构

Memcached 仅支持 key-value 存储，结构较 Redis 简单：

```go
type TenantStore struct {
    // Memcached 核心存储：key -> value + metadata
    items         map[string]*MemcachedItem
    // 多租户扩展
    instanceID    string
    usedBytes     int64
    memoryLimit   int64
    qpsLimit      int
    qpsCounter    int
    qpsWindow     time.Time
}

type MemcachedItem struct {
    Value      []byte
    Flags      uint32
    Expiration int32   // Unix timestamp 或相对秒数
    CreatedAt  time.Time
}
```

### 3.3 认证流程

Memcached 标准协议无内置认证，采用以下方案之一：

**方案 A：自定义首包认证（推荐）**

1. 连接建立后，客户端必须先发送：`auth <instance_id> <password>\r\n`
2. 服务端校验通过后返回：`OK\r\n`
3. 连接绑定到该 instance_id 的 TenantStore
4. 后续所有命令在该实例的 keyspace 内执行
5. 未认证连接收到的任何非 auth 命令均返回：`CLIENT_ERROR authentication required\r\n`

**方案 B：key 前缀**

1. 所有 key 强制加前缀：`<instance_id>:<user_key>`
2. 客户端连接时通过 `set namespace <instance_id>\r\n` 等自定义命令设置
3. 不推荐：需修改客户端，且易泄露

**本阶段采用方案 A**。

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

**副作用：** 删除该实例所有 keys，触发持久化更新（若启用）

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
  "memcached_port": 11211,
  "tenant_count": 15
}
```

---

## 5. 持久化

### 5.1 策略

Memcached 传统为纯内存无持久化。为与 QLite 产品体验一致，提供**可选快照持久化**：

- 定期将内存 dump 到文件，例如 `dump.mcd`
- 进程启动时从该文件加载

**默认**：可配置为关闭持久化，保持 Memcached 传统 ephemeral 特性。

### 5.2 存储格式

- 使用 JSON 或 gob 序列化，便于调试和扩展
- 每个租户独立序列化

**建议结构：**
```json
{
  "version": 1,
  "dumped_at": "2025-02-13T10:00:00Z",
  "tenants": {
    "qlite_u_a1b2": {
      "items": {
        "key1": {
          "value": "base64_encoded_value",
          "flags": 0,
          "expiration": 1707811200
        }
      }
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
  enabled: false   # 默认关闭，与 Memcached 传统行为一致
  path: /data/qlite-memcached/dump.mcd
  interval_minutes: 5
```

---

## 6. 支持的命令（Memcached ASCII 协议）

### 6.1 必须支持

| 类别 | 命令 | 说明 |
|------|------|------|
| 存储 | set, add, replace, append, prepend | 写入/更新 key-value |
| 读取 | get, gets | 获取单个或多个 key |
| 删除 | delete | 删除 key |
| 自增/自减 | incr, decr | 数值原子增减 |
| 认证 | auth | 自定义命令，见 3.3 |
| 其他 | quit, version | 连接管理 |

### 6.2 命令格式（ASCII 协议）

```
set <key> <flags> <exptime> <bytes> [noreply]\r\n
<value>\r\n

get <key1> [key2 ...]\r\n

delete <key> [noreply]\r\n

incr <key> <value> [noreply]\r\n
decr <key> <value> [noreply]\r\n
```

### 6.3 可选支持（Phase 2）

- flush_all（租户级，仅清空当前实例）
- stats（基础统计）
- touch（更新过期时间）

### 6.4 明确不支持

- cas（Compare-And-Swap）
- stats slabs / stats items（复杂统计）
- Binary Protocol
- 多线程 slab 分配器（采用简单 map 存储）

---

## 7. 资源限制

### 7.1 内存限制

- 写命令前检查：`usedBytes + delta <= memoryLimitBytes`
- 超限返回：`SERVER_ERROR memory limit exceeded\r\n`
- 估算：`len(key) + len(value) + len(flags) + 固定开销`

### 7.2 QPS 限制

- 滑动窗口：每秒允许 N 个命令
- 超限返回：`SERVER_ERROR rate limit exceeded\r\n`

### 7.3 默认配额（与 MySQL/Redis 对齐）

| 套餐 | 内存 | QPS |
|------|------|-----|
| Free | 50MB | 1000 |
| Pro | 256MB | 5000 |

### 7.4 单 key 大小限制

- 建议单 value 最大 1MB（可配置）
- 超限返回：`CLIENT_ERROR object too large\r\n`

---

## 8. 主站集成

### 8.1 主站侧

- 新增 `MemcachedInstance` 模型（类似 MySQLInstance、RedisInstance）
- 用户创建 Memcached 实例时，主站调用 qlite-memcached 的 `POST /api/v1/tenants`
- 用户删除实例时，主站调用 `DELETE /api/v1/tenants/:instance_id`
- 用户升级 Pro 时，主站调用 `PATCH` 更新配额

### 8.2 数据模型（主站）

```go
type MemcachedInstance struct {
    ID                uint
    UserID            uint
    InstanceName      string   // qlite_u_xxxx
    PasswordEncrypted string
    Status            InstanceStatus
    MemoryLimitBytes  int64
    QPSLimit          int
    BackendHost       string   // 公开连接地址
    BackendPort       int      // 如 11211
    CreatedAt         time.Time
    UpdatedAt         time.Time
}
```

### 8.3 连接信息

用户连接时：

- Host: `memcached.qlite.cloud`（或同 MySQL 的域名）
- Port: `11211`（共享）或 Pro 独立端口
- 认证：连接后首包发送 `auth qlite_u_xxxx <password>\r\n`

### 8.4 客户端集成示例

```go
// 使用 go-memcached 或类似库
conn, _ := net.Dial("tcp", "memcached.qlite.cloud:11211")
// 首包认证
conn.Write([]byte("auth qlite_u_a1b2 mypassword\r\n"))
// 读取 OK 响应
// 后续正常使用 set/get 等
conn.Write([]byte("set foo 0 3600 3\r\nbar\r\n"))
```

---

## 9. 配置

### 9.1 环境变量

| 变量 | 说明 | 默认 |
|------|------|------|
| MEMCACHED_LISTEN_ADDR | Memcached 协议监听地址 | :11211 |
| CONTROL_LISTEN_ADDR | REST 控制 API 监听地址 | 127.0.0.1:11212 |
| CONTROL_TOKEN | 控制 API 认证 token | - |
| PERSISTENCE_ENABLED | 是否启用持久化 | false |
| PERSISTENCE_PATH | 快照路径 | ./dump.mcd |
| PERSISTENCE_INTERVAL | 快照间隔（分钟） | 5 |
| MAX_ITEM_SIZE | 单 value 最大字节数 | 1048576 |

### 9.2 与主站通信

主站调用控制 API 时需携带：

```
Authorization: Bearer <CONTROL_TOKEN>
```

或 `X-API-Key: <CONTROL_TOKEN>`

---

## 10. 实现顺序

### Phase 1

1. 搭建 Memcached ASCII 协议解析器
2. 实现多租户骨架与 TenantStore
3. 实现 auth 与租户路由
4. 实现核心命令：set, get, add, replace, delete, incr, decr
5. 实现 REST 控制 API（创建、删除、查询）
6. 实现内存与 QPS 限制

### Phase 2

1. 主站集成（MemcachedInstance、Dashboard、API）
2. 支持 PATCH 更新配额
3. 可选持久化（dump + load）
4. 支持 flush、stats 等可选接口

### Phase 3

1. Pro 独立端口（可选）
2. Binary Protocol 支持（可选）
3. 性能优化

---

## 11. 依赖

- 标准库：`net`, `net/http`, `encoding/json`
- 可选：`github.com/bradfitz/gomemcache/memcache`（协议参考，非直接依赖）
- 自研 Memcached ASCII 协议解析与多租户引擎

---

## 12. 附录

### A. 错误响应约定（ASCII 协议）

| 错误 | 响应格式 |
|------|----------|
| 内存超限 | `SERVER_ERROR memory limit exceeded\r\n` |
| QPS 超限 | `SERVER_ERROR rate limit exceeded\r\n` |
| 认证失败 | `CLIENT_ERROR invalid password\r\n` |
| 需认证 | `CLIENT_ERROR authentication required\r\n` |
| key 不存在 | `NOT_FOUND\r\n`（delete 等） |
| value 过大 | `CLIENT_ERROR object too large\r\n` |

### B. Redis vs Memcached 差异对照

| 特性 | Redis | Memcached |
|------|-------|-----------|
| 数据模型 | 多种数据结构 | 仅 key-value |
| 协议 | RESP | ASCII / Binary |
| 认证 | AUTH | 无标准，自定义 auth |
| 持久化 | RDB/AOF | 传统无，可选快照 |
| 典型场景 | 缓存+会话+队列 | 纯缓存 |

### C. 版本

- 文档版本：1.0
- 更新日期：2025-02-13
