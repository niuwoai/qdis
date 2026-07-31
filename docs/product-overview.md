# QLite Redis Product Overview

> 最后更新：2026-07-31

## 版本

- 当前版本：1.16.0-rc3

## 设计思路

QLite Redis 是一个轻量级多租户 Redis 兼容服务。每个租户通过独立的 `instance_id` 与密码认证进入独立 keyspace，并在同一进程内共享 Redis 协议入口与控制面 API。

核心目标：
- 提供常用 Redis 数据结构与命令的轻量兼容实现。
- 在租户维度隔离数据、Pub/Sub 订阅空间与持久化数据。
- 通过内存、QPS、TPS 配额控制免费套餐或小规格实例的资源使用。
- 通过控制 API 创建、查询、更新、删除租户，并暴露健康与运行状态。

## 主要功能

- Redis 协议：字符串、哈希、列表、集合、有序集合、Stream、Pub/Sub。
- 租户级存储模式：默认 `disk_kv` 将 String value 存入 Pebble；可显式选择
  `memory` 保持纯内存模式，复杂数据结构始终驻留内存。
- `disk_kv` 的 Pebble GET 可并发执行；生命周期锁只在关闭或删除租户时独占，
  避免多连接读取被单把互斥锁串行化。
- 多逻辑数据库：每个租户支持 `SELECT 0-15`。
- 多租户认证：`AUTH username password` 中的 `username` 对应 `instance_id`。
- 资源限制：内存限制、QPS 限制、TPS 写入限制、单 IP 连接数限制。
- 持久化：v3 长度前缀二进制 RDB 记录流，保存租户存储模式并兼容读取 v2；支持多租户、多数据库与任意二进制
  Redis 字符串；兼容读取 v1 JSON 快照。
- 灾难恢复：RDB 基线加 AOF 增量、主快照损坏回退 `.bak`、AOF 末尾 torn write
  容错；运维边界与恢复演练见 `docs/DISASTER-RECOVERY.md`。
- 主从复制：支持 RDB bootstrap、AOF 流、epoch/offset 断点续传、从节点只读和
  手动 promote；暂不支持 Sentinel、Cluster 与自动选主。
- 控制 API：租户管理、健康检查、全局状态和租户状态查询。
- 可观测性：控制 API 响应头暴露 `X-QLite-Version`。
- 部署：支持预编译 linux/amd64 容器发布到 Harbor，以及 K8s 单节点
  StatefulSet、PVC、健康探针与 Secret 注入。

## 当前优化重点

- 控制面限速器会清理过期 IP，降低长时间运行的内存增长风险。
- IPv6 客户端地址解析使用标准库处理，减少日志与限速维度误判。
- 控制 API token 与租户密码比较使用常量时间比较。
- 租户配置更新会拒绝无效配额和空密码，避免误操作导致实例不可用。
- 写命令内存检查失败保持无副作用，避免配额拒绝后留下半写入 key。
- 持久化定时器对非正数间隔做默认值回退，降低配置错误造成启动崩溃的风险。
- 长空闲连接不会因为后台观测而丢失认证上下文，安全限流状态会定期老化。
- `LPUSH` 使用一次性预分配合并，避免长列表批量头插的 O(n²) 退化。
- RDB 快照写入会 fsync 文件与目录，并保留 `.bak` 备份用于主快照损坏时回退。
- Stream 快照字段会深拷贝，亚秒级 TTL 保存时向上取整，避免重启后变成永久 key。
- 控制 API 支持鉴权导出当前 RDB 快照，主快照缺失时可导出 `.bak` 备份。
- 可选 AOF append-only log 会记录租户控制变更与成功写命令，支持 `always/everysec/no` fsync 策略并在启动时回放。
- AOF rewrite 会先写入最新 RDB 基线并清空 AOF 增量日志，避免长期运行时日志无限增长。
- `SINTERCARD` / `ZINTERCARD` 直接从最小输入统计交集，支持 `LIMIT` 提前停止，
  不再构造各输入副本与完整交集；常见输入数量下计数路径为零堆分配。
- 每个 key 的类型、迭代位置与 TTL 标志压入 32 位元数据，过期时刻移入现有
  TTL 索引，`entry` 从 64 字节降到 48 字节；迭代索引再由 16B/string 槽压成
  约 9B/key，长于 254B 的 key 才进入稀疏长度表。10 万 string key 的强制
  GC 存活堆约 14.20MB，租户计量按新布局重新标定。
- 每个逻辑库有界复用最多 256 种、最长 16B 的高重复小值；APPEND 首次修改
  共享值时 copy-on-write。10 万个重复 3B 值的定向测试相对旧 order 与未复用
  值合计节省约 24.1B/key。
- RDB v2 保存为带 CRC64 的二进制记录流，加载时逐条直接写入最终 keyspace；
  key/value 与各数据结构的内嵌字符串都按原始字节编码。加载完成并校验整份
  快照前不会替换现有租户；绝对过期时间避免停机后把短 TTL 延长。原子替换、
  `.bak` 回退及 v1 JSON 读取兼容保持不变。
- RESP 读帧复用连接级 scratch 与输入缓冲，GET 读参数和命令派发为零分配；
  租户数据面查找改用不可变原子快照，QPS/TPS 当前秒计数使用原子加快速路径；
  普通 SET 覆盖已有 key 时不再分配短命 key 字符串。
- rc5 同机复测写入 949,879 个 3-byte key 后，QLite RSS 增量为
  151.14MiB（166.8B/key），Redis 7.2.5 为 105.30MiB（116.2B/key），
  放大率由 rc4 的 1.88x 降至 1.435x；剩余差额主要来自 Go map、独立
  entry 对象及 arena/span 空洞。
- `GOGC=50 + 3.5GiB` 下，970,000 × 2KiB 原始二进制值的 v2 RDB dump
  峰值只比 2.08GiB 稳态 RSS 高 169.36MiB；逐条恢复 2.627 秒可用，
  峰值 RSS 2.04GiB，全部 key 与抽样原始字节校验通过。
- `GOGC=100 + 8GiB` 的 256B、50 客户端、P=1 长跑中，QLite SET/GET
  为 121,930/140,659 req/s，达到同轮 Redis 的 62.8%/67.5%；大 keyspace
  P=16 SET/GET 已达到 Redis 的 98.7%/141.5%，无 Pipeline 协议循环仍是
  主要吞吐优化目标。
- 同一 256B、50 连接、2 客户端线程口径改用每连接 Pipeline 深度 16 后，
  QLite SET/GET 为 1,109,385/1,175,641 req/s，达到 Redis 7.2.5 的
  116.8%/105.9%。P=16 是 Pipeline 深度，不代表 16 个客户端线程。

## 待完成问题

- v1 JSON 快照已改用 `json.Decoder.Token` 逐层、逐 key 恢复，不再读取整文件或
  物化完整对象树；正常保存一次会升级到 v2。旧 JSON 中已经被替换的非法
  UTF-8 字节仍无法恢复。
- 继续 profile P=1 长跑中的协议写回、连接调度与偶发长尾；当前原子租户索引和
  限速计数微基准收益尚未稳定转化为端到端吞吐。
- 为 Redis 协议层补充更多 Go 单元测试，覆盖异常参数、过期键、内存估算与配额边界。
- 为持久化恢复增加快照兼容性测试数据，避免格式演进时破坏旧数据。
- 控制 API 可进一步抽象 JSON 错误响应，减少重复代码。
- 评估是否支持可信代理配置，以便在反向代理后更安全地使用 `X-Forwarded-For`。
