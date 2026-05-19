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
    "tps_limit": 100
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

- **连接**：PING, AUTH, QUIT
- **字符串**：GET, SET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET
- **键**：EXISTS, EXPIRE, TTL, PTTL, KEYS, SCAN, TYPE
- **哈希**：HGET, HSET, HGETALL, HDEL, HINCRBY
- **列表**：LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN
- **集合**：SADD, SREM, SMEMBERS, SISMEMBER, SCARD
- **有序集合**：ZADD, ZRANGE, ZREM, ZCARD
- **Stream**：XADD, XRANGE, XLEN, XREAD
- **Pub/Sub**：SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH, PUBSUB
- **服务器**：INFO, DBSIZE

## REST API

### POST /api/v1/tenants
创建租户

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
```

## 版本

当前版本：1.1.2-rc2

详见 [CHANGELOG.md](CHANGELOG.md)
