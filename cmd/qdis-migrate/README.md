# qdis-migrate：单库停写迁移

通过 RESP2 读取本地 Redis 7 单机或 QDis，导入 QDis。只接受明确指定的回环 IP:端口，不支持 URL、远程地址、集群、TLS、在线增量或直接读取 RDB/AOF。仅用于可信的本机隔离环境。QDis 限本工具编译时版本或 `1.17.0-rc3`。

## 操作

1. 在仓库根目录执行 `GOPROXY=off go build -mod=vendor -o qdis-migrate ./cmd/qdis-migrate`。确认备份可恢复、时钟一致，为目标准备独立的 `noeviction` 主库租户及足够配额。停掉两端业务写入、消费者和配置变更，保持至最终校验结束。
2. 由受控环境注入 `QDIS_MIGRATE_SOURCE_PASSWORD` 和 `QDIS_MIGRATE_TARGET_PASSWORD`，不接受命令行密码。QDis 必须提供租户和密码；Redis 未指定用户时使用默认账号，仅未指定用户且未提供源密码时可免认证。DB 默认均为 0，QDis 取 0–15。
3. `SRC_ADDR`、`DST_ADDR`、`DST_TENANT` 表示操作者明确设置的非密码参数。先只读预检。下例从 Redis 7 DB 0 导入 QDis DB 1；QDis 源换用 `-from qdis -source-user "$SRC_TENANT"`。可用 `-source-db` 指定其他源 DB。

```sh
./qdis-migrate -from redis7 -source "$SRC_ADDR" -report-dir check-source
./qdis-migrate -from redis7 -source "$SRC_ADDR" -target "$DST_ADDR" -target-user "$DST_TENANT" -target-db 1 -report-dir check-both
```

4. 审阅报告、核实下述 HLL 和脚本限制后才能显式写入。`-ack-limits` 表示人工确认，不绕过阻断。随后独立只读校验，抽查业务后再切流量。

```sh
./qdis-migrate -from redis7 -source "$SRC_ADDR" -target "$DST_ADDR" -target-user "$DST_TENANT" -target-db 1 -mode apply -ack-limits -report-dir import-01
./qdis-migrate -from redis7 -source "$SRC_ADDR" -target "$DST_ADDR" -target-user "$DST_TENANT" -target-db 1 -mode verify -report-dir verify-01
```

`-report-dir` 必填，每次在可信父目录中新建私有目录，输出 `report.json` 和 `report.md`。仅含汇总、固定错误码和人工确认事项，不含地址、账号、键值、摘要或错误帧原文。返回 0 表示就绪或校验通过，1 表示阻断、执行或报告失败，2 表示参数或目录错误。`check` 中目标缺键仅计数，`verify` 中则失败；只核对本次源库键，不删除目标额外键。

## 数据与限制

- 使用 `INFO`、`DBSIZE`、`SCAN`、`TYPE`、`PEXPIRETIME`。去重后对照源键数。TTL 取绝对 Unix 毫秒，持久键用 0。过期、越界或扫描数量差异会阻断，确认源稳定后重试。预检不是事务快照。
- QDis 源检查 `DUMP` v2 和 CRC64 后原样传递，保留二进制、分值、Stream 组、消费者、游标及 PEL。**不跨产品传 DUMP**。
- Redis 7 使用 `GET`、`LRANGE`、`SMEMBERS`、`HGETALL`、`ZRANGE WITHSCORES`、`XINFO STREAM/GROUPS` 和 `XRANGE` 构造 QDis v2 载荷。保留原始字节、流 ID、重复字段顺序、末尾 ID、最大删除 ID、累计写入数及空流。Redis 有组即阻断，即使 PEL 为零。Redis 7.4+ 需 `HPEXPIRETIME` 权限，任何字段级过期阻断。未知类型阻断。
- 二进制候选按非 UTF-8、NUL、CR、LF 筛查。阻断或中止时统计可能不完整。HLL 按 `HYLL` / `QLITEHLL` 魔数筛查，可能误判普通串。仅 QDis 原生定长格式可保留；Redis HLL 应从原始事件重建。人工核实 `PF*`、Lua、`EVALSHA`、`SCRIPT`、`FUNCTION` 调用与部署依赖，扫描无法证明兼容性，不搬迁脚本、账号、配置或订阅状态。
- `apply` 先完整预检，遇到阻断项或目标冲突则整批不开始。逐键重读源和目标，源与预检摘要不符即停止，值和绝对 TTL 一样直接跳过。单条 `RESTORE ... ABSTTL` **不使用 REPLACE**，立即读回目标 `DUMP` 的 SHA-256 和 `PEXPIRETIME` 核对。只读模式无需 `RESTORE` 权限。
- **无全库原子回滚**。失败或断线时可能部分键已写入，应答数不代表实际落库数。确认停写、容量和限流后换报告目录重跑相同 `apply`，重新扫源，以目标已落库的完整键为断点。冲突另选空库或人工处理；回退时保留原库并切回流量。
- 每连接 `-qps` 默认 100（1–10000），命令超时 15 秒。全库键名和每键摘要驻留内存，逐键读取整个值。单回复限 32 MiB、50 万帧、6 层嵌套，编码后单键载荷上限 32 MiB 减 64 字节。超限停止。

## 隔离测试

```sh
GOPROXY=off GOMAXPROCS=2 go test -mod=vendor -p 1 -run '^TestMigrate' ./cmd/qdis-migrate
GOPROXY=off GOMAXPROCS=2 go test -mod=vendor -p 1 -run '^TestStorageDumpBinaryAndGroupsRoundTrip$' ./internal/redis
```

使用临时目录、合成数据、动态回环端口和进程内 QDis。Redis 7 路径使用兼容 RESP2 读取及模拟版本回复，不能替代真实 Redis 7 迁移演练。
