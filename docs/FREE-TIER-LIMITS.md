# QLite Redis 免费套餐限制说明

## 1. 概述

QLite 免费 Redis 实例采用统一资源限制，兼顾成本与可用性，适用于小型应用、开发测试、PoC 等场景。

## 2. 默认限制

| 资源 | 限制值 | 说明 |
|------|--------|------|
| **内存** | 64 MB | 存活堆字节数（含容器开销），约 3 万条短 key |
| **QPS** | 500 | 每秒总命令数（读 + 写） |
| **TPS** | 100 | 每秒写命令数（仅写入操作） |

### 2.1 QPS 与 TPS 区别

| 指标 | 含义 | 计入的命令 |
|------|------|------------|
| **QPS** | 总命令数/秒 | 所有命令（GET、SET、HGET、HSET 等） |
| **TPS** | 写命令数/秒 | 仅修改数据的命令 |

**写命令**：SET、DEL、INCR、INCRBY、DECR、DECRBY、MSET、EXPIRE、HSET、HDEL、HINCRBY、LPUSH、RPUSH、LPOP、RPOP、SADD、SREM、ZADD、ZREM

**读命令**：GET、MGET、EXISTS、TTL、PTTL、KEYS、SCAN、TYPE、HGET、HGETALL、LRANGE、LLEN、SMEMBERS、SISMEMBER、SCARD、ZRANGE、ZCARD、INFO、DBSIZE

### 2.2 典型使用比例

- 读多写少场景：约 80% 读、20% 写 → 500 QPS 下约 100 TPS
- 500 QPS ≈ 4,320 万命令/天
- 100 TPS ≈ 864 万写操作/天

## 3. 超限行为

| 超限类型 | 客户端返回 | 说明 |
|----------|------------|------|
| 内存超限 | `ERR memory limit exceeded` | 写操作前检查，超限则拒绝 |
| QPS 超限 | `ERR rate limit exceeded` | 当前秒内命令数超过 500 |
| TPS 超限 | `ERR tps limit exceeded` | 当前秒内写命令数超过 100 |

## 4. API 创建示例

### 4.1 使用免费套餐默认值

```bash
curl -X POST http://127.0.0.1:16380/api/v1/tenants \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "instance_id": "qlite_u_xxx",
    "password": "your_password",
    "memory_limit_bytes": 67108864,
    "qps_limit": 500,
    "tps_limit": 100
  }'
```

### 4.2 参数说明

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| instance_id | string | 是 | 实例标识，格式如 `qlite_u_xxxx` |
| password | string | 是 | 连接密码 |
| memory_limit_bytes | int64 | 否 | 默认 67108864（64MB） |
| qps_limit | int | 否 | 默认 500 |
| tps_limit | int | 否 | 默认 500（若未指定） |

> 注意：主站创建免费实例时，应传入 `memory_limit_bytes: 67108864`、`qps_limit: 500`、`tps_limit: 100` 以应用免费套餐限制。

## 5. 适用场景

- 小型网站缓存、会话存储
- 接口限流、计数器
- 轻量级队列、排行榜
- 开发环境、测试环境
- 读多写少的应用

## 6. 升级路径

用户升级到付费套餐后，主站通过 PATCH 接口调整配额，例如：

```bash
curl -X PATCH http://127.0.0.1:16380/api/v1/tenants/qlite_u_xxx \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "memory_limit_bytes": 268435456,
    "qps_limit": 5000,
    "tps_limit": 1000
  }'
```

## 7. 配置常量参考

| 常量 | 值 | 说明 |
|------|-----|------|
| 64 MB | 67,108,864 字节 | 免费套餐内存 |
| 500 | /秒 | 免费套餐 QPS |
| 100 | /秒 | 免费套餐 TPS |
