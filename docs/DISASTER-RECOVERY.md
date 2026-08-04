# QDis 持久化、灾难恢复与主从运维

本文面向 `1.16.0-rc5`。目标是说明 `memory`、`disk_kv` 两类租户的数据落点、
恢复顺序、可接受的数据损失窗口，以及当前主从能力的边界。

## 1. 两种租户存储模式

| 模式 | String value | Key/类型/TTL 元数据 | Hash/List/Set/ZSet/Stream |
|------|--------------|---------------------|-------------------------------|
| `disk_kv`（默认） | Pebble 磁盘 | 内存 | 内存 |
| `memory` | 内存 | 内存 | 内存 |

`disk_kv` 只降低 String value 的常驻内存，不代表整个租户都已落盘。Pebble 普通
写入使用 `NoSync` 以保证性能，因此 Pebble 目录不能代替 RDB/AOF 备份；灾难恢复
的权威链路始终是“RDB 基线 + AOF 增量”。

创建租户时省略 `storage_mode` 即使用 `disk_kv`；仅对明确需要最低读延迟的租户
指定 `memory`：

```json
{
  "instance_id": "tenant-fast",
  "password": "<tenant-password>",
  "memory_limit_bytes": 67108864,
  "qps_limit": 500,
  "tps_limit": 100,
  "storage_mode": "memory"
}
```

## 2. RDB、AOF、DUMP/RESTORE

- RDB v3 保存所有租户、逻辑库、数据类型、TTL 和 `storage_mode`，写入时采用
  临时文件 fsync、旧快照备份、原子 rename 和目录 fsync。
- 主 RDB 损坏时自动尝试同目录的 `.bak`；主文件和备份都损坏时拒绝启动。
- AOF 记录租户控制面变更与成功的数据写命令，启动时先加载 RDB，再重放 AOF。
- AOF rewrite 在隔离 manager 中折叠旧 RDB 与边界前 AOF，边界后的在线写继续
  进入尾部；新 RDB 与尾部 AOF 使用事务标记成对切换，崩溃后自动回滚或前滚。
- AOF 开启时禁用独立周期 RDB dump，RDB 只随 rewrite 更新；否则较新 RDB 与
  完整 AOF 历史会让非幂等命令在重启时重复执行。AOF 关闭时仍周期保存 RDB。
- 进程崩溃留下的“文件末尾无换行半条 AOF”会被忽略；文件中段或完整行损坏仍
  拒绝加载，避免静默跳过已确认写入。
- `DUMP/RESTORE` 对两种租户均可用，但载荷是 QDis 私有格式，不保证能被原生
  Redis 直接读取。

### AOF fsync 策略

| `AOF_FSYNC` | 数据损失窗口 | 代价 |
|-------------|--------------|------|
| `always` | 每条成功返回的 AOF 写入均已 fsync | 写延迟和磁盘 IOPS 最高 |
| `everysec`（默认） | 极端掉电可能损失最近约 1 秒 | 推荐的生产折中 |
| `no` | 由操作系统刷盘决定，窗口不可控 | 不建议用于重要数据 |

推荐生产配置：

```text
PERSISTENCE_PATH=/var/lib/qdis/dump.rdb
PERSISTENCE_INTERVAL=5
AOF_ENABLED=true
AOF_PATH=/var/lib/qdis/appendonly.aof
AOF_FSYNC=everysec
DISK_KV_PATH=/var/lib/qdis/disk-kv
```

必须把 RDB、`.bak`、AOF 和 `disk-kv` 放在持久磁盘，并对整个 `/var/lib/qdis`
做一致性备份。备份是否有效以“定期恢复演练成功”为准，不以“文件存在”为准。

## 3. 启动与灾难恢复顺序

主节点启动时按以下顺序恢复：

1. 检查 AOF rewrite 事务标记；未提交事务回滚，已提交事务完成清理。
2. 加载主 RDB；失败时尝试 `.bak`。
3. 重放 AOF 增量；仅容忍末尾 torn write。
4. 打开 AOF 继续追加。
5. 启动 Redis 协议端口和控制 API。

建议演练流程：

1. 分别创建一个 `memory` 和一个 `disk_kv` 租户。
2. 对 String、Hash、List、Set、ZSet、Stream 与 TTL 写入已知校验数据。
3. 触发 RDB 后继续写入 AOF 增量。
4. 先测试正常重启，再测试 `SIGKILL`，最后在副本上测试 RDB 主文件损坏回退。
5. 恢复后核对租户模式、数据、TTL、租户隔离与 AOF 位点。

`1.16.0-rc5` 的自动化回归已覆盖双租户 RDB+AOF 恢复、String/Hash/List、模式
隔离、AOF 末尾半条记录、rewrite 期间并发尾部写、双文件切换崩溃恢复，以及
完整损坏记录必须失败。其他数据类型、DUMP/RESTORE 与 RDB `.bak` 回退由持久化
测试集覆盖。

仓库提供 `deploy/qdis.service` 与 `deploy/qdis.env.example` 作为单机 systemd
部署基线。示例使用 384MiB systemd 硬限制和 320MiB Go 软限制。

## 4. 主从复制

QDis 支持应用级一主多从热复制，但不实现 Redis 原生 `REPLICAOF/PSYNC/SYNC`。

- 从节点通过 `REPLICA_OF=http://<master-control-address>:16380` 指向主节点。
- `MASTER_TOKEN` 用于访问主节点控制 API；未设置时复用本机 `CONTROL_TOKEN`。
- 首次同步通过 RDB bootstrap 建立基线，随后通过 AOF NDJSON 流增量追赶。
- 复制位置使用 `(epoch, offset)`；短暂断流后从 offset 续传，AOF rewrite 导致
  epoch 变化时自动全量重同步。
- 从节点 Redis 数据面只读，写命令返回 `READONLY`。
- `POST /api/v1/replication/promote` 可手动将从节点提升为主节点。

主节点必须同时启用 RDB 与 AOF。不要简单把同一 StatefulSet/Deployment 的
`replicas` 调大，那会得到多个彼此独立、数据不一致的节点。

### 当前不具备

- Sentinel 或 Cluster。
- 自动健康判定、仲裁和自动选主。
- 防脑裂租约或 fencing。
- Redis 原生复制客户端兼容性。

因此目前应按“热备 + 外部监控 + 人工提升 + 修改服务发现/DNS”设计故障切换。
提升前必须确认旧主已隔离，避免双主写入；提升后重新配置其他从节点指向新主。

## 5. 监控与告警

- 监控进程 RSS、systemd `MemoryCurrent/MemoryMax`、磁盘空间和 inode。
- 监控 RDB 最近成功时间、AOF 文件大小、rewrite 失败日志和启动恢复错误。
- 从节点轮询 `GET /api/v1/replication/status`，对持续断流、重复 bootstrap、应用
  错误和追赶延迟告警。
- 磁盘使用达到 80% 前告警；磁盘满会同时威胁 Pebble、AOF 和 RDB。
- 384MiB 进程限制下，建议 `GO_MEMORY_LIMIT_BYTES` 低于 systemd 硬限制，给
  Go 之外的线程栈、mmap、Pebble cache 和内核缓冲留出余量。
