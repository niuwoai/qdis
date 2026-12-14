# QLite Redis - 多租户 Redis 服务

基于 [REDIS-REQUIREMENTS.md](docs/REDIS-REQUIREMENTS.md) 实现的多租户 Redis 服务。完整文档见 [docs/README.md](docs/README.md)。

## 特性

- ✅ 多租户隔离：每个 Redis 实例独立 keyspace，`AUTH username password` 认证，
  每租户支持 `SELECT 0-15` 多逻辑库
- ✅ 租户级存储模式：默认 `disk_kv` 将 String value 落盘 Pebble（key/类型/TTL
  与复杂结构仍在内存）；可显式选择 `memory` 保持纯内存
- ✅ 资源限制：内存上限、QPS（总命令）、TPS（写操作）、单 IP 连接数
- ✅ 持久化与灾备支持 RDB v3 二进制快照、AOF v2 增量、残尾隔离和自动重写。纯快照兼容读取 v2/v1。
- ✅ 主从热复制支持同代快照复用、按字节续传、只读副本和手动提升。
- ✅ 完整命令面：String / Hash / List / Set / ZSet / Stream / Pub-Sub / GEO /
  SORT / Lua 脚本（EVAL），RESP2 与 RESP3，与真实 Redis 逐字节差分对拍
- ✅ REST 控制 API：租户管理（`PATCH` 支持 `config_version` 乐观并发控制）、运行状态与细分指标（进程 RSS、容器内存、多路径磁盘/inode、请求结果统计）、AOF 运行时配置与在线重写、主从复制与探针
- ✅ 迁移与升级工具：[qdis-migrate](cmd/qdis-migrate/README.md) 单库停写预检/导入校验，以及 `qdis-bind-rdb` 旧版离线快照世代绑定
- ✅ 可选的[管理员工作台和 MCP 诊断](docs/mcp-diagnostics.md)：支持组织 OIDC 登录，管理员可预览共享数据，并按集群授予或撤销 AI 客户端的只读访问

## 管理工作台预览

以下为本机启动主从集群（`primary` + `replica-a`，开启 AOF 与 OIDC/MCP 只读诊断）后的实机验收截图，展示双语工作台、登录入口、授权确认、副本复制明细与移动端布局。点击任意截图可查看原图。

| 集群诊断与活动授权（简体中文） | Cluster diagnostics & active grants (English) |
| :---: | :---: |
| [![QDis 管理工作台：主从集群诊断预览与 MCP 活动授权](docs/screenshots/diagnostics-zh-CN.png)](docs/screenshots/diagnostics-zh-CN.png) | [![QDis admin console: cluster diagnostics and active MCP grants](docs/screenshots/diagnostics-en.png)](docs/screenshots/diagnostics-en.png) |

| 组织 OIDC 登录 | MCP 只读授权确认 |
| :---: | :---: |
| [![QDis 管理工作台：组织 OIDC 登录](docs/screenshots/login-zh-CN.png)](docs/screenshots/login-zh-CN.png) | [![QDis 管理工作台：MCP 只读授权确认](docs/screenshots/consent-zh-CN.png)](docs/screenshots/consent-zh-CN.png) |

| 副本节点明细（主从位点与延迟） | 移动端 / 窄屏布局（375px） |
| :---: | :---: |
| [![QDis 管理工作台：副本节点复制状态与资源明细](docs/screenshots/diagnostics-replica-zh-CN.png)](docs/screenshots/diagnostics-replica-zh-CN.png) | <a href="docs/screenshots/diagnostics-mobile-zh-CN.png"><img src="docs/screenshots/diagnostics-mobile-zh-CN.png" width="240" alt="QDis 管理工作台：移动端窄屏布局" /></a> |

更多截图说明与验收复现方式见 [docs/screenshots/README.md](docs/screenshots/README.md)。

## 快速开始

### 构建

```bash
go build ./cmd/qlite-redis
```

上述命令适用于原有服务及可选节点采样。需要内嵌双语工作台和 MCP 时，先使用 Node.js 22.18+ 和 Yarn Classic 1.22.22 构建静态资源，再将它们编入 Go 程序：

```bash
yarn --cwd web install --frozen-lockfile --ignore-scripts
yarn --cwd web build
go build -mod=vendor -tags qdis_web ./cmd/qlite-redis
```

默认关闭管理台、MCP 和采样。配置方法见 [OIDC 登录与集群诊断](docs/mcp-diagnostics.md)。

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

### Docker 与 Kubernetes

容器镜像使用宿主机预编译的 linux/amd64 二进制，Docker 构建过程不下载 Go
依赖或重新编译。构建本地镜像：

```bash
PUSH=0 IMAGE_REPO=qdis ./deploy/publish-image.sh
```

若镜像需要内嵌双语管理工作台和 MCP，先完成前端构建，再传入 `GOFLAGS=-tags=qdis_web`：

```bash
yarn --cwd web install --frozen-lockfile --ignore-scripts
yarn --cwd web build
GOFLAGS=-tags=qdis_web PUSH=0 PUSH_LATEST=0 IMAGE_REPO=qdis ./deploy/publish-image.sh
```

推送到自有镜像仓库时，显式提供仓库地址与镜像路径：

```bash
REGISTRY=registry.example.com IMAGE_REPO=your-org/qdis \
  ./deploy/publish-image.sh
```

Kubernetes 使用单副本 StatefulSet 和独占 PVC，完整步骤见
[deploy/k8s/README.md](deploy/k8s/README.md)。不要直接增加副本数；高可用需
按主从复制模式分别部署实例。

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
| REPLICA_OF | - | 非空即以从节点启动，值为主节点控制 API 地址（如 http://10.0.0.1:16380）|
| MASTER_TOKEN | 同 CONTROL_TOKEN | 从节点访问主节点控制 API 的 token |
| GO_MEMORY_LIMIT_BYTES | 0（不设置） | 进程级 Go 软内存上限，见「内存计量与容量规划」 |
| DISK_KV_PATH | ./data/disk-kv | `disk_kv` 租户的 Pebble 数据目录 |
| AOF_ENABLED | false | 是否启用 AOF 增量持久化；启用后周期 RDB dump 自动停用，由 rewrite 成对更新 RDB/AOF |
| AOF_PATH | ./appendonly.aof | AOF 文件路径 |
| AOF_FSYNC | everysec | AOF 同步策略：`always` / `everysec` / `no` |
| AOF_AUTO_REWRITE_BYTES | 268435456 | 自动 rewrite 触发阈值（字节），`0` 表示关闭 |
| AOF_REWRITE_REPLAY_BATCH | 500000 | 离线折叠每处理多少条 AOF 记录主动让步；`0` 关闭主动节流 |
| AOF_REWRITE_REPLAY_PAUSE_MS | 5 | 每次离线折叠让步时长（毫秒）；`0` 关闭主动节流 |
| GOGC | 100（Go 默认） | GC 目标百分比；50 属于内存优先压测档，2GB 实测会显著降低 RSS，但吞吐与 P99 代价较大，不建议未经压测直接用于生产 |
| QDIS_DIAGNOSTICS | -（默认关闭） | 可选管理工作台与 MCP 诊断 JSON 配置；需使用 `-tags qdis_web` 构建，详见 [docs/mcp-diagnostics.md](docs/mcp-diagnostics.md) |
| QDIS_OIDC_CLIENT_SECRET | - | 组织 OIDC 客户端密钥，仅在启用管理站点时由密钥管理注入 |
| QDIS_SAMPLE_KEY | -（默认关闭） | 节点内部只读采样（`GET /internal/diagnostics/sample`）的独立 Bearer 密钥；单独配置即可开放采样，不启动 Web/OIDC |
| QDIS_SAMPLE_UPSTREAM | - | 副本预期上游节点的公开别名，仅用于诊断比对，不改变实际复制来源 |
| QDIS_NODE_KEY_* | - | 管理站点按配置中 `key_env` 引用的各远端节点采样密钥，各节点密钥须互相独立 |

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
    "maxmemory_policy": "allkeys-lru",
    "storage_mode": "memory"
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

- **连接**：PING, AUTH, QUIT, SELECT, ECHO, HELLO
- **内省**：CLIENT（ID/GETNAME/SETNAME/SETINFO/INFO）, CONFIG GET, COMMAND（COUNT/INFO/DOCS/LIST/GETKEYS/GETKEYSANDFLAGS/HELP）
  - `COMMAND DOCS` 返回命令摘要、分组和版本信息。部分命令省略详细参数或复杂度。需要定位实际键时，请对完整命令使用 `COMMAND GETKEYS` 或 `COMMAND GETKEYSANDFLAGS`。
- **事务**：MULTI, EXEC, DISCARD, WATCH, UNWATCH
- **字符串**：GET, SET, SETNX, SETEX, PSETEX, GETSET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET, APPEND, STRLEN, GETRANGE, SETRANGE, SUBSTR, GETDEL, GETEX, INCRBYFLOAT, MSETNX, LCS
  - `SET` 支持 `EX` / `PX` / `EXAT` / `PXAT` / `KEEPTTL` / `NX` / `XX` / `GET` 选项
  - `LCS` 求最长公共子序列（不是子串），支持 `LEN` / `IDX` / `MINMATCHLEN` / `WITHMATCHLEN`；
    时间与空间都是 O(n*m)，两串长度之积超过 32M 时直接报错而不是把内存吃干
- **键**：EXISTS, EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, EXPIRETIME, PEXPIRETIME, PERSIST, TTL, PTTL, KEYS, SCAN, TYPE, RENAME, RENAMENX, COPY, UNLINK, TOUCH, RANDOMKEY, FLUSHDB, FLUSHALL
  - `KEYS` / `SCAN` 支持完整 glob：`*`、`?`、`[abc]`、`[^abc]`、`[a-z]` 与反斜杠转义
  - `SCAN` 支持 `MATCH` / `COUNT` / `TYPE`，需循环到游标为 `0`。`SCAN`、`HSCAN`、`SSCAN`、`ZSCAN` 按 `COUNT` 限制检查量，过滤可能返回空页。并发变更可能重复返回元素，调用方应去重，重启或切换节点后从 `0` 重新开始
  - `COPY source destination [DB index] [REPLACE]` 支持同一租户的 0 至 15 号库，保留绝对到期时间。跨库可同名，连接当前库不变
  - `EXPIRE`、`PEXPIRE`、`EXPIREAT`、`PEXPIREAT` 支持 `NX`、`XX`、`GT`、`LT`。`XX` 可与 `GT` 或 `LT` 组合，持久键按无限有效期比较。计数命令拒绝非规范整数及有符号 64 位溢出
- **哈希**：HGET, HSET, HMGET, HMSET, HGETALL, HDEL, HINCRBY, HINCRBYFLOAT, HLEN, HKEYS, HVALS, HEXISTS, HSETNX, HSTRLEN, HRANDFIELD, HSCAN
- **列表**：LPUSH, RPUSH, LPUSHX, RPUSHX, LPOP, RPOP, LMPOP, LRANGE, LLEN, LINDEX, LSET, LTRIM, LREM, LINSERT, LPOS, RPOPLPUSH, LMOVE
  - `LPOP` / `RPOP` 支持 count 参数
  - `LMPOP numkeys key... LEFT|RIGHT [COUNT n]` 从第一个非空的 key 上弹出
- **阻塞命令**：BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP, BZMPOP, BZPOPMIN, BZPOPMAX
  - 超时支持小数秒，`0` 表示无限等待；`MULTI` 与脚本内退化为非阻塞版本
  - `BZPOPMIN` / `BZPOPMAX` 回的是扁平的 `[key, member, score]` 三元组，
    与 `BZMPOP` 的嵌套形态不同
  - 写进 AOF/复制流的是**改写后的确定形式**（`BLMPOP` → `LPOP <实际的key> <实际条数>`）。
    原样记录会让重放挑中另一个 key，或者在没数据时把重放线程挂死。
    `test/aof_replay_test.rb` 打死进程后按 AOF 恢复，逐项比对状态
- **集合**：SADD, SREM, SMEMBERS, SISMEMBER, SMISMEMBER, SCARD, SINTER, SUNION, SDIFF, SINTERCARD, SINTERSTORE, SUNIONSTORE, SDIFFSTORE, SPOP, SRANDMEMBER, SMOVE, SSCAN
  - `SINTERCARD` 直接从最小集合统计交集，不物化结果；`LIMIT` 命中后立即停止
- **有序集合**：ZADD, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX,
  ZREVRANGEBYLEX, ZRANGESTORE, ZREM, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX,
  ZCARD, ZSCORE, ZMSCORE, ZCOUNT, ZLEXCOUNT, ZRANK, ZREVRANK, ZINCRBY, ZRANDMEMBER,
  ZPOPMIN, ZPOPMAX, ZMPOP, ZSCAN
  - `ZADD` 支持 `NX`、`XX`、`GT`、`LT`、`CH`、`INCR`。`ZRANK` 与 `ZREVRANK` 支持 `WITHSCORE`
  - `ZRANGE` 支持 `BYSCORE`、`BYLEX`、`REV`、`LIMIT`、`WITHSCORES`。`LIMIT` 只适用于分值或字典序范围，`BYLEX` 不与 `WITHSCORES` 组合
  - 区间端点支持 `-inf`、`+inf` 与 `(` 开区间
  - 字典序区间（`BYLEX`）端点用 `[x` / `(x` / `-` / `+`，只在所有成员分值相同时有意义
- **有序集合的集合运算**：ZUNION, ZINTER, ZDIFF, ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE, ZINTERCARD
  - 支持 `WEIGHTS` / `AGGREGATE SUM|MIN|MAX` / `WITHSCORES`
  - 遵循 Redis 的两处特例：权重为 `0` 乘无穷大得 `0`，`+inf` 与 `-inf` 相加得 `0`
  - 源可以是集合（按分值 1 计），目标已存在时无论原类型一律覆盖
- **位图**：SETBIT, GETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD, BITFIELD_RO
  - 位图即普通 string，两套命令互通；`BITCOUNT` / `BITPOS` 支持 `BYTE|BIT` 单位与负数下标
  - `BITOP` 支持 `AND|OR|XOR|NOT`，短操作数尾部补零，结果为空时删除目标 key
  - `BITFIELD` 把 string 当任意位宽整数数组读写：`GET|SET|INCRBY <type> <offset> [value]`
    加 `OVERFLOW WRAP|SAT|FAIL`。无符号最多 `u63`（返回值是有符号 64 位，`u64` 装不下），
    有符号最多 `i64`；偏移量带 `#` 前缀时以类型宽度为单位
  - `OVERFLOW` 是**位置相关**的：只影响其后的操作，一条命令里可以多次切换；
    `FAIL` 下溢出的那一项返回 nil，其余项照常执行
  - `BITFIELD` 与 `SETBIT` 一样原地改值，保留 TTL
- **HyperLogLog**：PFADD, PFCOUNT, PFMERGE
  - 2^14 寄存器，实测 5 万基数误差约 2%；存储格式为 qlite 私有，见「尚未支持」
- **Stream**：XADD, XRANGE, XREVRANGE, XLEN, XREAD, XDEL, XTRIM, XSETID
  - `XADD` 支持 `NOMKSTREAM` / `MAXLEN` / `MINID`（`~` 语法接受，但裁剪始终是精确的）
  - 字段保持插入顺序；ID 按数值比较（`10-1` 大于 `2-1`）
  - `XREAD` 和读取新消息的 `XREADGROUP` 支持 `BLOCK 毫秒数`，`0` 表示无限等待。事务、脚本和历史回放不会等待。重读待确认消息时只返回严格大于起点 ID 的记录
- **Stream 消费组**：XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER,
  XREADGROUP, XACK, XPENDING, XCLAIM, XAUTOCLAIM, XINFO STREAM|GROUPS|CONSUMERS
  - 组游标、PEL、消费者及认领结果随 key 持久化和复制，恢复范围取决于已保存或已复制的位点
- **Pub/Sub**：SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH, PUBSUB
- **地理位置**：GEOADD, GEOPOS, GEODIST, GEOHASH, GEOSEARCH, GEOSEARCHSTORE, GEORADIUS, GEORADIUSBYMEMBER（含 `_RO` 变体）
  - 底层就是 zset、score 是 52 位 geohash，`ZRANGE` / `ZREM` / TTL / 淘汰 / 复制全部沿用现成机制
  - 编码与 Redis 逐位一致，两边的 `ZSCORE`、`GEOPOS`、`GEOHASH` 输出相同
  - `GEOSEARCH` / `GEOSEARCHSTORE` 支持 `(0, 0)` 原点坐标，区分缺失源键与缺失成员；写入前拒绝冲突选项、越界坐标和负半径，合法搜索结果为空时清除目标 key
- **排序**：SORT, SORT_RO
  - 支持 `BY` / `LIMIT` / `GET` / `ASC|DESC` / `ALPHA` / `STORE`；`BY` 与 `GET` 支持 `key*->field` 的 hash 模式
  - 不带 `STORE` 时是纯读命令，从节点上可执行
- **脚本**：EVAL, EVALSHA, EVAL_RO, EVALSHA_RO, SCRIPT LOAD|EXISTS|FLUSH|HELP
  - 提供 `redis.call` / `pcall` / `error_reply` / `status_reply` / `sha1hex`，以及精简版 `cjson`
  - 脚本整体原子（与 `EXEC` 同级持事务屏障写锁），执行上限 5 秒
  - 脚本缓存按租户隔离；脚本内的阻塞命令退化为非阻塞
  - 脚本按实际产生的写效果传播，多条效果合并成一条日志，副本无需再次执行脚本
  - 编译产物按 SHA 缓存复用，同一份脚本只解析编译一次。实测端到端比缓存前快 4~6.7 倍，
    与真 Redis 的差距从慢 7.6~10.8 倍收窄到慢 1.6~1.9 倍（`redis-benchmark -P 16`，
    暴露纯服务端 CPU）；普通不带流水线的用法下往返时延占主导，只慢约 1.25 倍。
    剩下的差距来自 gopher-lua 解释器本身比 C Lua 慢，这是纯 Go 部署的既定代价
- **对象内省与转储**：OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ|HELP, DUMP, RESTORE
  - `OBJECT ENCODING` 返回 Redis 的编码名（listpack / hashtable / skiplist /
    intset / embstr / raw …），门限取 Redis 的默认配置。**但我们的内部结构
    与 Redis 不同**（列表是环形缓冲、集合与哈希是 Go map、有序集合是 map 加
    btree），这个字段表达的是「紧凑的小对象还是展开的大对象」这一层信息，
    不能用来推断实际内存布局
  - `DUMP` / `RESTORE` 的载荷格式是 qlite 私有的，见「尚未支持」
- **服务器**：INFO, DBSIZE, TIME, ROLE
- **协议**：RESP2 与 RESP3（`HELLO 3` 协商）
  - RESP3 下 `HGETALL` / `CONFIG GET` / `XINFO STREAM` 是 map，`SMEMBERS` /
    `SUNION` / `SINTER` / `SDIFF` / `SPOP key count` 是 set，`ZSCORE` /
    `ZINCRBY` / `GEOPOS` 等是 double，带 `WITHSCORES` 的范围查询变成二元组
    数组，Pub/Sub 消息是 push 帧
  - 这 22 处差异是拿真实 Redis 逐字节对拍出来的，见 `test/compat_test.rb`

## 迁入单个逻辑库

[qdis-migrate](cmd/qdis-migrate/README.md) 可在本机停写窗口预检 Redis 7 单机或 QDis 数据，按类型导入并逐键核对内容和绝对 TTL。默认只读。目标必须使用 `noeviction`，已有不同值的键会阻断导入。Redis 的 HLL 和带消费组的流需单独处理，脚本依赖须另行核实。导入不提供全库回滚，切换前保留原库与备份。

## 尚未支持

以下 Redis 能力当前未实现，使用前请确认业务不依赖：

- `CONFIG SET`（配额与策略按租户下发，请用控制 API）
- 脚本的 `SCRIPT KILL` 与 `FUNCTION` 系列（脚本靠 5 秒执行上限兜底，不支持手动 kill）
- Sentinel、Cluster（一主多从的热复制已支持，见 `REPLICA_OF`）
- 淘汰策略中的 LFU：`allkeys-lfu` / `volatile-lfu`
- **`SETRANGE` 在中间改写时仍是 O(n)**：`APPEND` 与向后扩展的 `SETRANGE` 已是
  摊还 O(1)，但改写已有字节必须换一块新 buffer（这是零拷贝读的安全前提），
  因此那条路径仍要复制整串。反复改写同一个大串的用法要留意。
- **`GEOSEARCHSTORE ... STOREDIST` 的完整精度距离与 Redis 有约 1e-14 的相对
  误差**（190 公里上差 2e-11 米）：Go 的 `math.Sin/Cos/Asin` 与 C 的 libm 差
  1 ULP。`GEODIST` 与 `WITHDIST` 输出到 4 位小数，看不出区别；主从一致性
  不受影响（两端跑同一份 Go 代码）。
- **Lua 编译错误的具体措辞与 Redis 不同**（两套语法分析器），错误码与
  `user_script:行号` 一致。
- **`DUMP` 的载荷与真实 Redis 不互通**：尾部结构（2 字节版本号 + 8 字节 CRC64）
  一致，但值本身是 qlite 私有的序列化。要互通就得把 Redis 整套 RDB 值编码
  实现一遍，而我们的内部结构本来就不同。同实例、qlite 集群内的搬迁不受影响，
  跨到真 Redis 需按业务重建。
- **v2 RDB 已按原始字节保存任意 Redis 字符串**：key/value、集合成员及
  Stream 内嵌字段都不经过 UTF-8 转码，并以 CRC64 检查完整性。旧 v1 JSON
  快照仍可读取并在下次保存时迁移；但旧文件里已经被 JSON 替换掉的非法 UTF-8
  字节无法事后还原。
- **`SMEMBERS` / `HGETALL` 的返回顺序与 Redis 不同**：Redis 的小集合走 listpack
  恰好保持插入序，我们用 Go map 是随机序。Redis 文档把这两者的顺序定义为
  「未指定」，依赖它本来就不安全，但从 Redis 迁移过来时值得留意。
- **`OBJECT IDLETIME` 在非 LRU 淘汰策略下反映的是「距上次写入多久」**而不是
  「距上次访问多久」：读命令只在 LRU 类策略下刷新访问时钟，这是为了让默认的
  `noeviction` 不为此付出代价。
- **`XINFO STREAM` 的 `radix-tree-keys` / `radix-tree-nodes` 是为兼容输出形状
  而折算的**，我们的存储是切片，没有基数树，别拿它们估算内存。
- **HyperLogLog 与真实 Redis 的二进制格式不互通**：Redis 用 6 位打包加稀疏
  编码，本实现用每寄存器一字节的私有稠密表（每个 HLL key 固定 16KB）。
  qlite↔qlite 的复制与持久化不受影响，但 HLL 无法在两种实现之间直接搬迁，
  跨实例迁移需按业务重建。

## 内存计量与容量规划

`memory_limit_bytes` 统计的是**存活堆字节数**，含 Go 容器开销（map 桶、
string header 等），实测与 `runtime.ReadMemStats` 的偏差在 4% 以内。
各类型的开销系数由 `TestMeasureMemoryOverhead` 实测标定。

但**进程 RSS 通常是存活堆的约 2 倍**：Go 默认 `GOGC=100`，堆会长到存活量的
两倍才触发回收，且运行时不会立刻把空闲页还给操作系统。实测 30 万条短 key：

| 指标 | 数值 |
|------|------|
| 账面 `used_bytes` | 59.9 MB |
| 存活堆（ReadMemStats） | 58.8 MB（账面/存活堆 = 1.02x）|
| 进程 RSS 增长 | 118.9 MB（约 2 倍）|

因此容量规划要用 `GO_MEMORY_LIMIT_BYTES` 给进程设软上限，并让**所有租户配额
之和不超过它的一半**：

```bash
# 宿主机给 2 GB，则所有租户配额之和建议不超过 1 GB
export GO_MEMORY_LIMIT_BYTES=2147483648
```

设了之后，Go 运行时会在接近上限时加大回收力度（内存压力转成 CPU 开销），
而不是等着被 OOM killer 杀掉。

rc6 完整报告补充了 256B、50 连接、2 客户端线程的 P=16 对拍：QLite
SET/GET 为 1,109,385/1,175,641 req/s，分别达到 Redis 7.2.5 的
116.8%/105.9%。这里 P=16 表示每连接的 Pipeline 深度，不是 16 个线程。

同机 95 万个 3-byte key 对拍中，QLite RSS 增量为 151.14MiB，
Redis 7.2.5 为 105.30MiB，放大率已由 rc4 的 1.88x 收敛至 1.435x
（rc3 为 2.98x）。970,000 × 2KiB 原始二进制值的 RDB v2 重载耗时由
12.983 秒降到 2.627 秒，峰值 RSS 由 3.91GiB 降到 2.04GiB；dump 峰值
只比稳态高 169.36MiB。P=1 长跑仍为 Redis 的 62.8%/67.5%，是下一轮明确
目标。完整参数、延迟与重载结果可通过
[`test/perf_optimization_test.rb`](test/perf_optimization_test.rb) 复跑，或查看
[`reports/perf-optimization-1.15.0-rc6.md`](reports/perf-optimization-1.15.0-rc6.md)。

## 性能压测

以下数据均为与**同机 Redis 7.2.5（关闭 RDB/AOF）** 对拍。除注明外：Apple
M2 / 24 GiB、50 连接、`GOGC=100`、8 GiB Go 软上限；P=16 表示每连接的
Pipeline 深度。完整口径见
[`reports/perf-bottleneck-1.15.0-rc7.md`](reports/perf-bottleneck-1.15.0-rc7.md)
与
[`reports/perf-official-aligned-1.15.0-rc3.md`](reports/perf-official-aligned-1.15.0-rc3.md)。

### memory 模式（纯内存）与 Redis 相当

| 场景 | 命令 | QLite (req/s) | Redis 7.2.5 (req/s) | QLite / Redis |
|------|------|------:|------:|------:|
| 256B、无流水线（P=1） | SET | 144,538 | 217,202 | 66.5% |
| 256B、无流水线（P=1） | GET | 146,925 | 197,887 | 74.2% |
| 256B、流水线 P=16 | SET | 1,329,787 | 1,428,163 | 93.1% |
| 256B、流水线 P=16 | GET | 1,664,447 | 1,666,111 | 99.9% |
| 3B、100 万随机 key、P=16 | SET | 911,577 | 906,892 | 100.5% |
| 3B、100 万随机 key、P=16 | GET | 1,571,503 | 1,075,269 | 146.1% |

带流水线的高吞吐形态下 GET 与 Redis 基本持平（99.9%～146%）、SET 达到
93%～100%；无流水线的单往返 P=1 约为 Redis 的 2/3～3/4，差距主要在单命令
往返路径。2GB 热数据集（三轮中位数）P=1 为 Redis 的 79.5%～88.5%，
P=16 GET 为 95.2%～129.5%、SET 为 77.1%。`EVAL` 端到端约慢 1.6～1.9 倍
（gopher-lua 解释器代价，见「支持的命令」）。

### disk_kv 模式（String 落盘 Pebble）

`disk_kv` 只把 String value 移到 Pebble，key/类型/TTL 元数据与
Hash/List/Set/ZSet/Stream 仍在内存，适合大 value、低常驻内存场景。
1.16.0-rc2 移除了租户级 Pebble 全局互斥锁，Pebble I/O 可并发执行。
同机 20 万随机 key、256B value、50 连接、P=16 复测：

| 指标 | 优化前 | 优化后 |
|------|------:|------:|
| GET 吞吐 | 54,301 req/s | 226,706 req/s（4.17x） |
| 平均延迟 | 13.729 ms | 3.257 ms |
| P99 延迟 | 27.343 ms | 10.847 ms |

String value 落盘后不再计入常驻内存；磁盘 IO 不能替代 RDB/AOF 备份，
灾备边界见 [docs/DISASTER-RECOVERY.md](docs/DISASTER-RECOVERY.md)。

## REST API

除探针外，`/api/v1/*` 需通过 `Authorization: Bearer <CONTROL_TOKEN>` 或 `X-API-Key: <CONTROL_TOKEN>` 认证，响应头附带 `X-QLite-Version`。完整字段与错误码见 [docs/API.md](docs/API.md)。

### 租户管理
- `POST /api/v1/tenants`：创建租户。默认 `storage_mode` 为 `disk_kv`（可选 `memory`）；可选 `maxmemory_policy`，取值 `noeviction`（默认）、`allkeys-lru`、`volatile-lru`、`allkeys-random`、`volatile-random`、`volatile-ttl`。
- `GET /api/v1/tenants/:instance_id`：查询租户配置与当前 `config_version`。
- `PATCH /api/v1/tenants/:instance_id`：更新配额、淘汰策略或密码；建议携带 `config_version` 做乐观并发控制（版本不匹配返回 409）。
- `DELETE /api/v1/tenants/:instance_id`：删除租户。
- `GET /api/v1/tenants/:instance_id/stats`：获取租户用量、键数、连接数与配置版本。

### 状态、持久化与复制
- `GET /api/v1/status`：查询全局或指定租户（`?instance_id=...`）状态，细分进程当前/峰值 RSS、Linux 容器 cgroup 内存、RDB/AOF/disk_kv 各存储路径磁盘空间与 inode、Pebble 块缓存及 `requests`（`received` / `succeeded` / `failed` / `rate_limited`）统计。
- `GET /api/v1/rdb/export`：导出当前 RDB 快照（主快照缺失时可回退 `.bak`；带 `?epoch=...` 时严格校验主快照世代）。
- `POST /api/v1/aof/rewrite`：触发非阻塞 AOF 在线重写（并发执行返回 409）。
- `GET /api/v1/aof/config` 与 `PUT /api/v1/aof/config`：查询重写状态、上次成功/尝试/失败时间、耗时、失败累计和待写字节，并可在运行时动态调整 `auto_rewrite_bytes`（无需重启）。
- `/api/v1/replication/*`：`GET /status`、`POST /bootstrap`、`GET /stream`、`POST /promote`，用于主从位点观测、同代基线引导、断点续传与手动升主。

### GET /api/v1/live 和 GET /api/v1/health

`live` 检查进程存活。`health` 检查就绪，副本未追平初始位点、复制断链或已检测到 AOF、磁盘 KV 故障时返回 503。两个探针均免认证。

启用 AOF 时，`always` 等待同步落盘，`everysec` 和 `no` 在缓冲接收后即可回复。同步失败返回 `MISCONF`，本次写入可能已生效，请先核对数据再重试。日志故障会阻止后续写入。

### 可选管理工作台与 MCP 诊断路由

配置 `QDIS_DIAGNOSTICS`（带 `qdis_web` 标签构建）或 `QDIS_SAMPLE_KEY` 后，同一控制端口按需挂载 `/admin/*`、`/oauth/*`、`/.well-known/oauth-*`、`/mcp` 与 `/internal/diagnostics/sample`。这些路由默认关闭（返回 404），认证、请求体上限与限流与 `/api/v1/*` 完全隔离，详见 [docs/mcp-diagnostics.md](docs/mcp-diagnostics.md) 与 [docs/API.md](docs/API.md)。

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

# 差分测试：同样的命令分别发给真 Redis 与 qlite，逐字节比对（含错误文案）
ruby test/compat_test.rb

# AOF 重放：kill -9 打死进程后按 AOF 恢复，验证不确定命令已固化成确定形式
ruby test/aof_replay_test.rb

# 报告输出到 reports/*.{json,md}
```

进程级隔离验收使用独立目录和动态回环端口。除 `diagnostics_test.rb` 外参数均为绝对路径，每次运行使用尚不存在的报告目录，输出 JSON 和 Markdown 两份报告。

| 入口 | 参数顺序 | 覆盖范围 |
|---|---|---|
| [P0 持久化与复制](test/rc3_p0_test.rb) | 服务、报告目录 | 28 项持久化、残尾隔离、世代绑定、事务/WATCH、配额淘汰与主从复制验收（支持 `QDIS_TEST_TIME_SCALE`） |
| [命令和资源](test/p1_test.rb) | 服务、报告目录、可选的 Redis 7 参考程序 | 两种存储及参考行为 |
| [控制面](test/p1_control_test.rb) | 服务、报告目录 | 状态、并发更新、自动重写失败与恢复、追平和断主后的角色与探针 |
| [迁移](test/migration_cli_test.rb) | 服务、迁移程序、Redis 7 参考程序、报告目录 | 预检、导入、重启、重试与拒绝 |
| [升级](test/p1_upgrade_test.rb) | 1.17.0-rc3 服务、1.18.0-rc1 服务、报告目录 | 两种存储下验证纯快照、快照配日志、索引计量和新版写入后重启 |
| [客户端](test/p1_clients.rb) | 服务、报告目录 | 仅使用本地依赖，缺失时退出码为 3，未运行的客户端单列 |
| [诊断与采样](test/diagnostics_test.rb) | 带 `qdis_web` 标签的服务二进制 | 默认关闭校验、节点采样凭据隔离、无刷盘采样与脱敏校验（报告输出至 `reports/`） |

Go 单元测试与浏览器验收：

```bash
go test -race ./...

# 包含内嵌管理工作台与 MCP 诊断的完整测试（需先执行 yarn --cwd web build）
go test -mod=vendor -tags qdis_web -race ./...

# Chrome 端到端浏览器验收（桌面/窄屏、中英切换、OIDC 登录、授权确认、MCP SSE 与撤销）
yarn --cwd test/browser install --frozen-lockfile --ignore-scripts
QDIS_BROWSER_TEST=1 go test -mod=vendor -tags qdis_web -count=1 -run '^TestConsoleBrowser$' -v ./internal/adminplane

# 交集计数性能回归（旧物化路径与只计数路径同机对比）
go test ./internal/redis -run '^$' -bench 'SInterCard|ZInterCard' -benchmem
```

## 版本

当前版本为 1.18.0-rc1。

[管理台与 MCP 诊断](docs/mcp-diagnostics.md)为独立可选功能，不属于已有控制 API 的开放权限。

**升级前请先停写并核验完整备份。** 1.17.0-rc3 已配对的 RDB 和 AOF 可在隔离环境直接验证恢复。新扫描索引增加部分集合的配额估算，切换前需核对用量。新版拒绝把未绑定的 RDB 与日志尾部直接组合。离线转换工具 `cmd/qdis-bind-rdb` 仅接收核验过的未绑定 v3 完整快照和空 AOF 副本，输出到新目录。详见[灾备与升级说明](docs/DISASTER-RECOVERY.md)和[架构说明](ARCHITECTURE.md)。

详见 [CHANGELOG.md](CHANGELOG.md)
