# Changelog

All notable changes to this project will be documented in this file.

## [1.1.2-rc6] - 2026-05-19

### Added
- 新增 `POST /api/v1/aof/rewrite`，支持在 AOF 开启时手动压缩 append-only log。

### Changed
- AOF rewrite 会短暂阻塞持久化写命令，先写入最新 RDB 基线，再清空 AOF 增量日志，避免重放时重复执行写命令。

## [1.1.2-rc5] - 2026-05-19

### Added
- 新增可选 AOF append-only log，支持记录成功 Redis 写命令和租户创建、更新、删除控制面变更。
- 新增 `AOF_ENABLED`、`AOF_PATH`、`AOF_FSYNC` 配置，支持 `always`、`everysec`、`no` 三种 fsync 策略。
- 启动时在加载 RDB 后回放 AOF，用于降低两次 RDB 快照之间的单机数据丢失窗口。

## [1.1.2-rc4] - 2026-05-19

### Added
- 控制 API 新增 `GET /api/v1/rdb/export`，支持鉴权下载当前 RDB 快照文件。
- RDB 导出在主快照缺失时可回退导出 `.bak` 备份，并通过响应头标记备份来源与文件大小。

## [1.1.2-rc3] - 2026-05-19

### Fixed
- RDB 快照写入增加目录创建、文件 fsync、目录 fsync 与 `.bak` 备份回退，提高单机断电/异常退出后的恢复韧性。
- RDB 加载在主快照损坏时自动尝试 `.bak` 备份，降低单文件损坏造成无法启动的风险。
- Stream 快照字段改为深拷贝，避免 Dump 释放租户锁后 JSON 编码与写入命令共享 map。
- TTL 快照对亚秒级剩余时间向上取整，避免重启后短 TTL key 被恢复成永久 key。
- `EXPIRE key 0` 现在按 Redis 语义删除 key，并让 `KEYS`/`SCAN` 跳过已过期 key。
- logger 在未显式初始化时安全回退到默认 slog，避免测试或早期错误路径触发 nil panic。

## [1.1.2-rc2] - 2026-05-19

### Fixed
- 长时间空闲但仍存活的 Redis 连接不再被后台清理误删认证上下文，避免下一条命令被误判为未认证。
- AUTH 失败记录与未认证命令限流状态增加老化清理，降低长时间公网运行时的内存增长风险。
- RDB 定时快照 goroutine 改为捕获本次 ticker，避免停止过程中读取可变字段。
- `LPUSH` 批量头插改为一次性预分配合并，保持 Redis 顺序语义并避免 O(n²) 退化。

## [1.1.2-rc1] - 2026-05-19

### Fixed
- API 限速器增加过期 IP 清理，避免长期运行时限速表持续增长。
- API 客户端 IP 解析支持 IPv6 `RemoteAddr`，避免把 IPv6 地址截断。
- 控制 API token 与 Redis 租户密码使用常量时间比较，并修复密码更新与认证读取之间的数据竞争风险。
- PATCH 租户配置时拒绝非正数配额与空密码，避免把租户更新成不可用状态。
- 写命令在内存限制检查失败时不再留下半写入数据，并修复删除 key 后内存统计回收不完整的问题。
- RDB 持久化间隔配置为非正数时回退到默认值，避免 `time.NewTicker` panic。
- Ruby 集成测试支持通过 `BINARY_PATH` 与 `DUMP_PATH` 指定测试产物和持久化文件。

## [1.1.2] - 2026-03-15

### Fixed
- **Goroutine 泄露**：修复 RDB 持久化定时器可能重复启动的问题，添加启动前检查
- **Goroutine 泄露**：修复 Tenant 过期清理 goroutine 可能重复启动的问题，添加启动状态标记
- **内存泄露**：为连接上下文（connCtxs）添加自动清理机制，防止长期运行时 map 无限增长
- **性能优化**：重构 RDB 持久化流程，将数据收集与序列化分离，缩短租户锁持有时间
- **资源清理**：完善临时文件清理逻辑，确保写入失败时清理 .tmp 文件

## [1.1.1] - 2026-02-17

### Fixed
- 单 IP 连接数统计：改用 connCtxs 实时计数，修复已断连接未及时摘除导致计数虚高的问题
- 支持 `MAX_CONN_PER_IP` 环境变量覆盖默认值（默认 50）

## [1.1.0] - 2025-02-15

### Added
- **Stream**：XADD, XRANGE, XLEN, XREAD（支持 MAXLEN 裁剪），持久化
- **Pub/Sub**：SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH, PUBSUB CHANNELS/NUMSUB/NUMPAT
- 多租户严格隔离：Stream 按 keyspace 隔离，Pub/Sub 按 instanceID 独立订阅空间

## [1.0.2-rc1] - 2025-02-13

### Added
- REST API `/api/v1/status`：返回空间占用、进程内存、磁盘剩余、CPU 负载、当前 QPS
- 支持 `?instance_id=xxx` 查询指定租户的内存占用与当前 QPS

## [1.0.1-rc1] - 2025-02-13

### Added
- 逻辑数据库：支持 SELECT 0–15 切换 16 个逻辑数据库
- 持久化支持多 db：RDB 格式包含 Databases 字段，兼容旧单 db 格式
- REST API 响应头 X-QLite-Version 标识版本号
- docs/COMMAND-DB-AUDIT.md 命令与逻辑数据库使用说明
- deploy/ 部署配置（systemd、env.example）

### Changed
- 内部架构：TenantStore 管理 16 个 RedisDB，按 selectedDB 路由
- connCtx 增加 selectedDB，未认证时允许 SELECT

## [1.0.0-rc4] - 2025-02-13

### Added
- 安全防护：AUTH 暴力破解限制（5 次/分钟锁 5 分钟）
- 安全防护：单 IP 连接数限制（50）
- 安全防护：未认证命令限速（PING/AUTH/QUIT 20 次/秒）
- 安全防护：API 按 IP 限速、请求体 1MB、空 token 拒绝
- docs/SECURITY.md 安全说明文档

### Changed
- 未认证命令限速从 100 次/秒调整为 20 次/秒

## [1.0.0-rc3] - 2025-02-13

### Changed
- 默认配额调整为免费套餐：64MB 内存、500 QPS、100 TPS
- 新增 docs/README.md 文档索引

## [1.0.0-rc2] - 2025-02-13

### Added
- TPS（写操作/秒）限制：独立于 QPS，仅对写命令（SET、HSET、LPUSH 等）计费
- 创建/更新租户支持 `tps_limit` 参数，默认 500

## [1.0.0-rc1] - 2025-02-13

### Added
- 多租户 Redis 服务实现
- 基于 redcon 的 RESP 协议支持
- AUTH 认证与租户路由
- REST 控制 API（创建、删除、查询租户、统计、健康检查）
- PATCH /api/v1/tenants/:id 接口：支持更新内存限制、QPS 限制、密码
- 内存限制与 QPS 限制
- RDB 风格持久化（JSON 格式）
- Ruby 测试脚本（test/run_tests.rb）
- 支持的命令：
  - 连接：PING, AUTH, QUIT
  - 字符串：GET, SET, DEL, INCR, INCRBY, DECR, DECRBY, MGET, MSET
  - 键：EXISTS, EXPIRE, TTL, PTTL, KEYS, SCAN, TYPE
  - 哈希：HGET, HSET, HGETALL, HDEL, HINCRBY
  - 列表：LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN
  - 集合：SADD, SREM, SMEMBERS, SISMEMBER
  - 有序集合：ZADD, ZRANGE, ZREM, ZCARD
  - 服务器：INFO, DBSIZE
