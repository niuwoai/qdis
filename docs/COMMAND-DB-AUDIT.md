# Redis 命令与逻辑数据库（SELECT）重定盘点

本文档盘点所有已实现命令在逻辑数据库（0–15）前提下的重定情况。

## 命令分类

### 1. 与 keyspace 无关（不依赖 db）

| 命令 | 说明 | 路由 |
|------|------|------|
| AUTH | 认证 | 未认证处理，无 db |
| PING | 心跳 | 无 db |
| QUIT | 断开连接 | 无 db |
| SELECT | 切换逻辑数据库 | 无 db（修改 connCtx.selectedDB） |
| INFO | 服务器信息 | 接收 tenant，不读写 keyspace |

### 2. 字符串命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| GET | (conn, tenant, db, args) | 从 db 读 stringKeys |
| SET | (conn, tenant, db, args) | 写 db，tenant 用于内存统计；支持 EX/PX/EXAT/PXAT/KEEPTTL/NX/XX/GET |
| SETNX | (conn, tenant, db, args) | 仅 key 不存在时写入，返回 1/0 |
| SETEX | (conn, tenant, db, args) | 秒级过期写入，复用 applySet |
| PSETEX | (conn, tenant, db, args) | 毫秒级过期写入，复用 applySet |
| GETSET | (conn, tenant, db, args) | 返回旧值并写入新值，清除 TTL |
| DEL | (conn, db, args) | db.DeleteKey |
| INCR | (conn, tenant, db, args) | db.stringKeys + tenant.usedBytes |
| INCRBY | (conn, tenant, db, args) | 同上 |
| DECR | (conn, tenant, db, args) | 同上 |
| DECRBY | (conn, tenant, db, args) | 同上 |
| MGET | (conn, db, args) | db.stringKeys |
| MSET | (conn, tenant, db, args) | db.stringKeys + tenant.usedBytes |

### 3. 键命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| EXISTS | (conn, db, args) | db.keys |
| EXPIRE | (conn, db, args) | db.ttl |
| TTL | (conn, db, args) | db.ttl |
| PTTL | (conn, db, args) | db.ttl |
| KEYS | (conn, db, args) | db.keys |
| SCAN | (conn, db, args) | db.order 游标分批 + db.keys 取类型 |
| TYPE | (conn, db, args) | db.keys |

### 4. 哈希命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| HGET | (conn, db, args) | db.hashKeys |
| HSET | (conn, tenant, db, args) | db.hashKeys + tenant.usedBytes |
| HGETALL | (conn, db, args) | db.hashKeys |
| HDEL | (conn, tenant, db, args) | db.hashKeys + tenant.usedBytes |
| HINCRBY | (conn, tenant, db, args) | db.hashKeys + tenant.usedBytes |

### 5. 列表命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| LPUSH | (conn, tenant, db, args) | db.listKeys + tenant.usedBytes |
| RPUSH | (conn, tenant, db, args) | db.listKeys + tenant.usedBytes |
| LPOP | (conn, tenant, db, args) | db.listKeys + tenant.usedBytes |
| RPOP | (conn, tenant, db, args) | db.listKeys + tenant.usedBytes |
| LRANGE | (conn, db, args) | db.listKeys |
| LLEN | (conn, db, args) | db.listKeys |

### 6. 集合命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| SADD | (conn, tenant, db, args) | db.setKeys + tenant.usedBytes |
| SREM | (conn, tenant, db, args) | db.setKeys + tenant.usedBytes |
| SMEMBERS | (conn, db, args) | db.setKeys |
| SISMEMBER | (conn, db, args) | db.setKeys |
| SCARD | (conn, db, args) | db.setKeys |

### 7. 有序集合命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| ZADD | (conn, tenant, db, args) | db.sortedsetKeys + tenant.usedBytes |
| ZRANGE | (conn, db, args) | db.sortedsetKeys |
| ZREM | (conn, tenant, db, args) | db.sortedsetKeys + tenant.usedBytes |
| ZCARD | (conn, db, args) | db.sortedsetKeys |

### 8. 服务器命令（已重定）

| 命令 | 签名 | 说明 |
|------|------|------|
| INFO | (conn, tenant, args) | 不读写 keyspace |
| DBSIZE | (conn, db, args) | **db.GetKeyCount()** 返回当前 db 的 key 数量 |

## 结论

- **全部 34 个命令** 均已正确重定：读写 keyspace 的命令均使用 `db *RedisDB`，内存/配额相关使用 `tenant *TenantStore`。
- **DBSIZE** 返回当前选中 db 的 key 数量，与 Redis 行为一致。
- **handleCommand** 通过 `db := tenant.GetDB(getSelectedDB(conn))` 取当前 db，并传入 `routeCommand`。
