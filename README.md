# QLite Redis - 多租户 Redis 服务

基于 [REDIS-REQUIREMENTS.md](docs/REDIS-REQUIREMENTS.md) 实现的多租户 Redis 服务。完整文档见 [docs/README.md](docs/README.md)。

## 特性

- ✅ 多租户隔离：每个 Redis 实例独立 keyspace
- ✅ 资源限制：内存上限、QPS（总命令）、TPS（写操作）
- ✅ REST 控制 API：创建、删除、查询租户
- ✅ RDB 持久化：JSON 格式快照
- ✅ RESP 协议：兼容标准 Redis 客户端

## 快速开始

### 构建

```bash
go build ./cmd/qlite-redis
```

### 运行

```bash
# 设置环境变量（可选）
export REDIS_LISTEN_ADDR=:16379
export CONTROL_LISTEN_ADDR=127.0.0.1:16380
export CONTROL_TOKEN=your-secret-token
export PERSISTENCE_PATH=./dump.rdb
export PERSISTENCE_INTERVAL=5

# 运行服务
./qlite-redis
```

## 配置

| 环境变量 | 默认值 | 说明 |
|---------|--------|------|
| REDIS_LISTEN_ADDR | :16379 | Redis 协议监听地址 |
| CONTROL_LISTEN_ADDR | 127.0.0.1:16380 | REST API 监听地址 |
| CONTROL_TOKEN | - | 控制 API 认证 token |
| PERSISTENCE_PATH | ./dump.rdb | RDB 快照路径 |
| PERSISTENCE_INTERVAL | 5 | 快照间隔（分钟） |
| LOG_LEVEL | info | 日志级别（debug/info/warn/error） |
| LOG_FORMAT | json | 日志格式（json 生产推荐，text 开发可读） |
| MAX_CONN_PER_IP | 10000 | 单 IP 最大连接数 |
| UNAUTH_CMD_PER_SEC | 1000 | 未认证命令每 IP 每秒上限 |
| AUTH_MAX_FAILURES | 100 | AUTH 连续失败多少次后锁定该 IP |
| AUTH_LOCKOUT_SECONDS | 60 | AUTH 锁定时长（秒） |

安全阈值均按**来源 IP** 统计。默认值面向「客户端集中在少量应用服务器或位于
NAT/负载均衡之后」的常见部署，直接暴露公网时应调低。详见
[docs/SECURITY.md](docs/SECURITY.md)。

## 使用示例

### 1. 创建租户（REST API）

```bash
curl -X POST http://127.0.0.1:16380/api/v1/tenants \
  -H "Authorization: Bearer your-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "instance_id": "qlite_u_a1b2",
    "password": "mypassword",
    "memory_limit_bytes": 67108864,
    "qps_limit": 500,
    "tps_limit": 100,
    "maxmemory_policy": "allkeys-lru"
  }'
```

### 2. 连接 Redis（使用 redis-cli）

```bash
redis-cli -h 127.0.0.1 -p 16379
> AUTH qlite_u_a1b2 mypassword
OK
> SET foo bar
OK
> GET foo
"bar"
```

### 3. 查询租户统计

```bash
curl http://127.0.0.1:16380/api/v1/tenants/qlite_u_a1b2/stats \
  -H "Authorization: Bearer your-secret-token"
```

## 支持的命令

- **连接**：PING, AUTH, QUIT, SELECT
- **事务**：MULTI, EXEC, DISCARD, WATCH, UNWATCH
- **字符串**：GET, SET, SETNX, SETEX, PSETEX, GETSET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET
  - `SET` 支持 `EX` / `PX` / `EXAT` / `PXAT` / `KEEPTTL` / `NX` / `XX` / `GET` 选项
- **键**：EXISTS, EXPIRE, TTL, PTTL, KEYS, SCAN, TYPE
  - `KEYS` / `SCAN` 支持完整 glob：`*`、`?`、`[abc]`、`[^abc]`、`[a-z]` 与反斜杠转义
  - `SCAN` 支持 `MATCH` / `COUNT` / `TYPE`，按游标分批返回，需循环到游标为 `0`
- **哈希**：HGET, HSET, HGETALL, HDEL, HINCRBY
- **列表**：LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN, LINDEX, LSET, LTRIM, LREM, LINSERT, LPOS, RPOPLPUSH, LMOVE
  - `LPOP` / `RPOP` 支持 count 参数
- **阻塞命令**：BLPOP, BRPOP, BLMOVE, BRPOPLPUSH
  - 超时支持小数秒，`0` 表示无限等待；`MULTI` 内退化为非阻塞版本
- **集合**：SADD, SREM, SMEMBERS, SISMEMBER, SCARD
- **有序集合**：ZADD, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZREM, ZCARD, ZSCORE, ZCOUNT, ZRANK, ZREVRANK, ZINCRBY
  - `ZRANGE` 支持 `WITHSCORES` / `REV`；`ZRANGEBYSCORE` 支持 `LIMIT` / `WITHSCORES`
  - 区间端点支持 `-inf`、`+inf` 与 `(` 开区间
- **Stream**：XADD, XRANGE, XLEN, XREAD
- **Pub/Sub**：SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH, PUBSUB
- **服务器**：INFO, DBSIZE

## 尚未支持

以下 Redis 能力当前未实现，使用前请确认业务不依赖：

- 脚本：`EVAL` / `EVALSHA` / `SCRIPT`
- 有序集合的阻塞命令：`BZPOPMIN` / `BZPOPMAX`
- RESP3 与 `HELLO`、`CLIENT`、`CONFIG`、`COMMAND`
- Stream 消费组：`XGROUP` / `XREADGROUP` / `XACK`
- 位图、HyperLogLog、GEO
- 主从复制、Sentinel、Cluster
- 淘汰策略中的 LFU：`allkeys-lfu` / `volatile-lfu`

**内存计量按逻辑字节数统计，实际 RSS 约为其 3.6 倍**——`memory_limit_bytes`
目前不等于宿主机上的真实占用，按它规划容量会在预期的四分之一处 OOM。
这一项将单独修正。

## REST API

### POST /api/v1/tenants
创建租户。可选 `maxmemory_policy`，取值 `noeviction`（默认）、`allkeys-lru`、
`volatile-lru`、`allkeys-random`、`volatile-random`、`volatile-ttl`。

### DELETE /api/v1/tenants/:instance_id
删除租户

### GET /api/v1/tenants/:instance_id
查询租户信息

### GET /api/v1/tenants/:instance_id/stats
获取租户统计

### GET /api/v1/health
健康检查

## 测试

需安装 Ruby 和 redis gem：`gem install redis`

```bash
# 综合测试：REST API + 全部 Redis 命令（20 轮读写）
ruby test/run_tests.rb

# 持久化测试：多租户、多数据、多读写、重启验证
ruby test/persistence_test.rb

# P0 缺陷回归：锁语义、类型校验、Pub/Sub 投递、SCAN 游标、连接限速
ruby test/p0_regression_test.rb

# 功能端到端：事务、WATCH、列表与有序集合命令
ruby test/feature_test.rb

# 报告输出到 reports/*.{json,md}
```

Go 单元测试：

```bash
go test -race ./...
```

## 版本

当前版本：1.6.0-rc1

详见 [CHANGELOG.md](CHANGELOG.md)
