# Changelog

All notable changes to this project will be documented in this file.

## [1.18.0-rc1] - 2026-12-14

### Added
- 增加条件过期、ZADD 条件更新与增量、ZRANGE 分值和字典序范围、排名返回分值、跨库 COPY、Stream 可取消阻塞读取和 COMMAND 键规格查询。
- 新增 [qdis-migrate](cmd/qdis-migrate/README.md)，支持停写预检、按类型导入与逐键校验。默认只读，目标冲突或无法保留的状态会阻断导入。
- 租户 PATCH 支持 `config_version` 并发控制。补充请求结果、重写状态、复制进度、存储路径容量、inode 与内存分项。
- 新增可选中英双语运维工作台，支持组织 OIDC 登录、按组映射集群、预览和授权管理。构建标签为 `qdis_web`，未配置时默认关闭。
- 新增 MCP Streamable HTTP 端点，提供集群概览、复制、持久化和资源四个只读工具。客户端通过独立 OAuth 授权码与 PKCE 取得单集群短期权限，可随时撤销。诊断结果通过禁止缓存的 SSE 响应返回。
- 新增本机无刷盘采样及 HTTPS 节点聚合，启动时校验各远端节点的采样凭据互相独立。工作台区分空清单、缺测、真实零值和过期采样，显示复制位点可比性、快照盘和 AOF 盘容量及已知写入故障。原控制 API 的认证与持久化格式保持不变。

### Fixed
- 拒绝非规范整数和溢出。修复扫描期间删除导致的漏项、大集合扫描一次返回全部、消费组历史重读重复起点、重复 HELLO 协商及租户连接计数问题。
- 配置更新在用量与版本校验、日志确认后一次发布。最近一次重写失败不会覆盖成功时间。
- Stream 阻塞读因断连取消时计入失败，并丢弃该连接尚未执行的流水线命令。
- GEOADD 按有序集合的净增量预检配额。集合与地理位置 STORE 保护输入键，按目标通知 WATCH，支持替换其他类型的值。
- GEOSEARCH 和 GEOSEARCHSTORE 接受原点坐标，区分缺失的源键与缺失的成员。地理查询在写入前拒绝冲突的中心点和范围、越界坐标及负半径。

### Upgrade
- 沿用 1.17.0-rc3 的快照与日志格式，保留旧版地理查询空目标与重复存储选项的回放语义。旧节点不能保证识别新版写命令，升级前须保留成套备份，回滚使用旧版对应备份。扫描游标及配置版本需重新获取。

## [1.17.0-rc3] - 2026-12-13

### Fixed
- 普通写、事务、Lua 与阻塞弹出统一在 AOF 接受写入后回复。`always` 同步到磁盘，异步故障锁定首次错误并拒绝后续写。控制面不再忽略日志错误。
- AOF v2 无损保存二进制参数和租户淘汰策略。按执行时间回放实际变更，修复 TTL、条件未命中、重复弹出及 Stream 消费组认领漂移。残尾先隔离再修复，完整坏行阻止启动。
- 重写绑定 RDB 世代与继承增量，拒绝错配恢复。多从复用基线，副本追平并校验后才切换读视图。封堵副本事务、阻塞和控制面写入。手动提升先固化基线，再按配置启用持久化并开放写入。
- 修正事务内切库、PING、DISCARD、WATCH 过期与跨库失效。多键删除和弹出只通知实际改变的键，消费组成功投递通知对应流。修复同名 COPY、超配额 RESTORE、集合自淘汰、无日志时淘汰记录积累、多流部分投递和磁盘故障误报成功。
- 端口绑定失败非零退出。`/api/v1/live` 用于存活探针，`/api/v1/health` 在副本未同步、断链或存储异常时返回 503。

### Tests
- 增加 28 项隔离进程验收，核对 `INCR` 前后的绝对到期时间。慢速测试机可以通过 `QDIS_TEST_TIME_SCALE`（默认 1，最高 10）调整测试数据的存活期与等待时间，报告记录实际倍率。

### Upgrade
- 已经重写过的旧版 RDB 与 AOF 缺少世代绑定，不能直接按新版文件对加载。请先阅读[升级与恢复步骤](docs/DISASTER-RECOVERY.md)。`qdis-bind-rdb` 只接受经独立核对的旧版 v3 完整快照和停写重写后的空日志副本，输出到新目录。回滚须使用原版本及对应的完整备份。

## [1.17.0-rc2] - 2026-08-07

### Changed
- 合并两条并行的 AOF rewrite 非阻塞化实现：保留 1.16.0-rc5/rc6 的
  「隔离 manager 离线折叠 + 事务化双文件切换 + 中断恢复」引擎（具备崩溃
  一致性保证并经 15 分钟压测验证），弃用 1.17.0-rc1 的 sidelog 分流引擎；
  1.17.0-rc1 的 `GET/PUT /api/v1/aof/config` 运行时配置接口与「并发
  rewrite 后到者返回 409（`ErrRewriteInProgress`）」语义完整保留，
  已接入保留引擎。`TestRewriteKeepsConcurrentWrites` 并发差分测试与
  运行时调阈值测试一并保留，用于验证保留引擎在并发写入下不丢不重。

## [1.16.0-rc6] - 2026-08-05

### Fixed
- AOF rewrite 不再在全局 `seqMu` 写锁内复制离线折叠期间积累的完整尾部。
  新实现先在锁外分轮追赶固定区间，只在原子切换时复制最后一小段；磁盘持续
  追不上在线写入时安全放弃本轮并退避重试，避免 rewrite 尾声再次出现秒级
  全局停顿和连接池超时。
- 自动 rewrite 失败后增加冷却退避，避免高 I/O 压力下每次 AOF flush 都立即
  重启一轮昂贵折叠。

### Added
- 新增周期 RDB Dump 与 AOF 恢复语义的回归测试：复现「独立周期快照不截断
  AOF，重启后 rdb.Load()+aof.Replay() 将快照前的 INCR 双重应用」的历史缺陷，
  并对照验证 Rewrite 事务化基线路径恢复正确，固化 main.go 中 AOF 模式下
  禁用周期 Dump 的门控（1.16.0-rc5 引入）不被回退。

### Performance
- 离线 AOF 前缀回放默认每 50 万条主动让步 5ms，可通过
  `AOF_REWRITE_REPLAY_BATCH` 与 `AOF_REWRITE_REPLAY_PAUSE_MS` 调整或关闭，
  降低大 keyspace 折叠与在线请求争抢 CPU/磁盘造成的尾延迟。
- 自动 rewrite 冷却时间会取“一分钟”与“上次 rewrite 耗时”的较大值，
  避免大数据集长期维持过高的后台折叠占空比；默认触发阈值由 64MiB 调整为
  256MiB，并改用 64 位配置解析。
- 单租户 RESP3 Lua 租约热路径以 1000 rps 连续压测 15 分钟：900,000 次请求
  全部成功，p95 1.797ms、p99 10.403ms；两次自动 rewrite 均成功且无
  pool timeout。重启后 900,000 条 Stream 与请求索引完整一致。

## [1.16.0-rc5] - 2026-08-05

### Fixed
- AOF rewrite 改为在隔离 manager 中离线折叠“旧 RDB + 已固化 AOF 前缀”，
  GB 级 keyspace 的重放、编码与落盘不再全程持有全局 `seqMu`；切换时保留边界
  后的在线写入，并用事务标记保证 RDB/AOF 双文件崩溃恢复一致。
- AOF 模式不再独立执行周期 RDB dump，避免重启时把较新 RDB 与完整 AOF 历史
  叠加，导致 `INCR`、`RPUSH`、`XADD` 等非幂等命令重复回放。
- 修复 `HELLO 3 AUTH username password` 返回成功却未认证连接的问题；RESP3
  客户端（包括 go-redis v9）现在可在 HELLO 握手中完成认证与 `SETNAME`。
- 后台 AOF rewrite 与停机关闭互斥，防止关闭文件后 rewrite 留下未完成暂存文件；
  `disk_kv` 租户的离线折叠使用独立 Pebble 目录，不接触在线数据文件。

## [1.17.0-rc1] - 2026-08-07（rewrite 实现已被 1.17.0-rc2 取代）

### Performance
- AOF rewrite 不再全程独占顺序屏障：dump 阶段数据写命令照常并行追加，
  只冻结控制面（建/删/改租户）。快照之后的增量按租户在 AOF 屏障内分流到
  sidelog，截断后写为新纪元开头，不丢不重（含 INCR 等非幂等命令）。
  全局写阻塞窗口从「整次 RDB dump（数据量大时数秒）」缩小到「单租户快照
  深拷贝 + 一次文件截断」。压测中 rewrite 完成前后的连接池超时长尾由此消除。
- 并发触发 rewrite 时（手动 API 与自动阈值撞车）后到者返回
  `ErrRewriteInProgress`，控制 API 映射为 409，不再串行排队重复执行。

### Added
- 新增 `GET/PUT /api/v1/aof/config` 控制接口：运行时查询与调整自动 rewrite
  阈值（`auto_rewrite_bytes`，0 = 关闭），并返回 rewrite 运行状态、上次
  rewrite 时间与当前 AOF 字节数；无需重启进程。重启后恢复为环境变量
  `AOF_AUTO_REWRITE_BYTES` 的值。

## [1.16.0-rc4] - 2026-08-02

### Security
- 移除文档、容器发布脚本和 Kubernetes 清单中的私有镜像仓库服务器信息；
  发布目标改为显式配置，默认仅构建本地镜像。

## [1.16.0-rc3] - 2026-07-31

### Fixed
- AOF 恢复现在可安全忽略进程崩溃或断电留下的末尾半条 JSON 记录；仅对无换行的
  最后一条损坏记录容错，文件中段或已有换行的损坏记录仍拒绝加载。
- 新增 `memory` 与 `disk_kv` 双租户组合灾难恢复测试，覆盖 RDB 基线、AOF 增量、
  String 与集合类型、存储模式隔离及 AOF torn write。

### Added
- 新增持久化、灾难恢复与主从运维文档，并提供 `qdis.service` systemd 单元：
  以非 root 用户运行、限制 384MiB 内存并启用基础沙箱加固。
- README 同步最新功能与压测数据：新增 memory / disk_kv 两种模式的性能对拍
  章节；仓库地址迁移至 `https://github.com/niuwoai/qdis`。

## [1.16.0-rc2] - 2026-07-31

### Performance
- 移除 `disk_kv` 普通 GET/SET 路径上的租户级 Pebble 全局互斥锁。Pebble I/O
  现在可并发执行，数据库首次打开使用独立短锁，关闭和删除租户继续通过生命周期
  写锁等待在途请求，避免并发访问已关闭数据库。
- 新增 32 路并发磁盘读取 race 覆盖，验证同一热点 Key 并发读取的数据完整性。
- 同机 20 万随机 Key、256B value、50 连接复测：P=16 GET 从优化前
  54,301 提升到 226,706 req/s（4.17 倍），平均延迟从 13.729ms 降至
  3.257ms，P99 从 27.343ms 降至 10.847ms。

### Fixed
- 修复 AOF 手写 JSON 编码器漏写 `storage_mode`，导致 `disk_kv` 租户仅靠 AOF
  恢复时错误退回 `memory` 的问题；新增 AOF、RDB 与 DUMP/RESTORE 专项往返测试。

## [1.16.0-rc1] - 2026-07-31

### Added
- 新增租户级 `storage_mode`：新建租户默认使用 `disk_kv`，普通 String value
  存入 Pebble；显式指定 `memory` 可保留原有纯内存行为，Hash、List、Set、
  ZSet 与 Stream 仍驻留内存。
- 新增 `DISK_KV_PATH` 配置，Kubernetes 默认使用 PVC 下的 `/data/disk-kv`。

### Changed
- RDB 二进制格式升级到 v3 并持久化租户存储模式，同时兼容读取 v2 快照；
  AOF 租户创建记录同步保存 `storage_mode`。旧 RDB/AOF 未记录该字段时继续
  按 `memory` 恢复，避免升级时未经声明地改变存量租户延迟特征。

## [1.15.0-rc7] - 2026-07-30

### Added
- 新增宿主机预编译、Docker 仅打包产物的容器发布流程；支持将 linux/amd64
  的版本标签与 `latest` 推送到自定义镜像仓库，并回读远端 manifest 校验
  digest 与平台。
- 新增 Kubernetes 单节点 StatefulSet 清单，包含 20GiB 独占 PVC、Redis
  与控制面 ClusterIP Service、启动/就绪/存活探针、非 root 只读根文件系统、
  8GiB Pod 内存限制和 6GiB Go 软内存上限。
- 新增 K8s Secret 与私有仓库 imagePullSecret 配置说明；真实控制 token 和
  镜像仓库凭据不进入 Git。

## [1.15.0-rc6] - 2026-07-30

### Added
- 性能回归脚本新增独立的 256B、P=16 阶段：默认使用 50 个连接、2 个
  `redis-benchmark` 客户端线程，对 QLite 与 Redis 7.2.5 分别执行
  500 万次 SET 和 GET。JSON 使用 `p16_256byte_pipeline` 独立记录，
  Markdown 明确区分 Pipeline 深度、连接数与客户端线程数。
- `PERF_PHASES=p16` 可单独复跑该阶段；也可通过 `PERF_BASELINE_REPORT`
  合并既有 P=1、大 keyspace 与 RDB 结果，生成带来源标记的完整报告。

### Performance
- 同机正式对拍使用 256B value、50 个连接、2 个客户端线程、每命令
  500 万请求。P=16 时 QLite SET/GET 为 1,109,385/1,175,641 req/s，
  Redis 7.2.5 为 950,029/1,110,124 req/s，QLite 分别达到
  116.8%/105.9%。
- P=16 的 QLite SET/GET P99 为 2.207ms/1.359ms，Redis 为
  1.711ms/1.471ms；SET 吞吐领先但尾延迟仍高 29.0%，GET 则同时领先
  吞吐并降低约 7.6% P99。

## [1.15.0-rc5] - 2026-07-30

### Performance
- **RDB v2 改为可校验的二进制记录流，并把启动恢复改成逐条装载**。key/value、
  hash 字段、集合成员和 Stream 内嵌字符串均按原始字节编码；加载时直接写入
  最终 keyspace，不再同时保留整文件缓冲、完整解码对象树和最终数据库。
  1 万 key × 256B 的加载微基准约 21～30ms、4.07MB 分配。
- **key 迭代索引由 16B/string 槽压缩为 8B 指针 + 1B 长度**，超过 254B 的
  key 才使用稀疏长度表；`SCAN`、`RANDOMKEY`、淘汰与 O(1) 尾填洞共用紧凑
  访问器。10 万 string key 的强制 GC 存活堆由 rc4 的约 14.98MB 降至
  14.19MB，固定容器开销约 93.9B/key。
- **高重复短值做有界驻留**。每个逻辑库最多缓存 256 种、最长 16B 的只读
  初始值，APPEND 首次写入时 copy-on-write；重复 3B 值的 10 万 key 测试
  节省约 15.9B/key，唯一值 workload 的额外常驻量被限制在几 KiB。
- 租户数据面查找改为控制面发布的不可变原子快照，QPS/TPS 当前秒计数由
  CAS 重试循环改为原子加快速路径；普通 `SET` 覆盖已有 key 时借用本帧 key，
  不再产生短命的 key 字符串分配。
- 同机完整复测中，双方均写入 949,879 个 3-byte key：QLite RSS 增量从
  rc4 的 197.11MiB 降至 151.14MiB，Redis 为 105.30MiB，放大率由
  1.88x 收敛至 1.435x；P=16 SET/GET 为 85.64 万/148.66 万 req/s，
  分别达到 Redis 7.2.5 的 98.7%/141.5%。
- 970,000 × 2KiB 原始二进制值复测中，v2 快照为 1.88GiB，dump 峰值仅比
  2.08GiB 稳态 RSS 高 169.36MiB；逐条恢复 2.627 秒可用，峰值 RSS
  2.04GiB。相对 rc4 JSON 恢复的 12.983 秒和 3.91GiB，分别改善
  4.94 倍和 47.8%，且任意非 UTF-8 样本校验通过。
- 256B、50 客户端、500 万请求的 P=1 长跑中，QLite SET/GET 为
  121,930/140,659 req/s，达到同轮 Redis 的 62.8%/67.5%。原子租户索引与
  限速计数的微基准收益尚未稳定转化为端到端吞吐，协议循环仍是后续优化项。

### Fixed
- RDB v2 使用绝对纳秒过期时刻，停机时间不会延长短 TTL；加载时已经过期的
  条目直接跳过。
- RDB v2 末尾 CRC64 在任何租户安装前完成校验，损坏主快照可回退 `.bak`，
  两份均损坏时保持现有内存数据不变。
- v1 JSON 快照继续兼容读取，并在下一次保存时自动迁移为 v2。

## [1.15.0-rc4] - 2026-07-30

### Performance
- **小 key 元数据再缩 25%**。将迭代位置、值类型和 TTL 标志压入一个
  `uint32`，过期时刻移到现有 TTL 索引；`entry` 从 64 字节降到 48 字节，
  不使用 `unsafe.Pointer` 多态布局。10 万 string key 强制 GC 的存活堆由
  约 16.60MB 降到 14.98MB，约节省 16B/key；租户内存计量同步重新标定。
- **RDB 保存改为有界流式编码**。按租户收集和释放快照，字符串值复用不可变
  buffer，并以 32KiB 块直接进行 JSON 转义；每个 value 不再调用
  `json.Marshal` 生成临时编码缓冲，也不再生成完整字符串副本和完整 JSON
  缓冲。`.tmp fsync → .bak fsync → rename → 目录 fsync` 的原子语义及旧快照
  格式保持兼容。970,000 × 2KiB 数据下，Go heap 峰值从 rc3 的 5.492GiB
  降至 2.19GiB，RSS 峰值 2.26GiB，快照 2.445 秒完成并通过重载校验。
- **无 Pipeline 协议循环减掉常驻分配**。本地固定 redcon v1.6.2 热路径补丁，
  复用命令/参数/标记 scratch，直接读取连接缓冲，RESP 帧不再整包复制；跨
  4KiB 边界时前移未消费尾部并复用容量。Apple M2 单核微基准中，RESP
  GET/SET 解帧约 28ns/34ns、均为 0B/0 alloc；完整 GET 派发约 91ns、
  0B/0 alloc。
- GET/SET 命令名增加 ASCII 快速识别，GET 参数在同步只读周期内借用读缓冲；
  QPS/TPS 秒级窗口使用进程级 100ms 缓存时钟，移除 redcon 单连接串行模型下
  的重复响应锁。完整 SET 派发约 198ns、71B/2 alloc。
- 同机端到端复测：256B、50 客户端、2 客户端线程、500 万请求、P=1 时，
  QLite SET/GET 为 151,387/152,541 req/s，达到 Redis 7.2.5 的
  67.4%/68.7%；约 95 万个 3-byte key 的 RSS 增量为 Redis 的 1.88x，
  低于 rc3 的 2.98x。

### Fixed
- `COPY` 在源 key 带 TTL 时不再重复计入 TTL 固定成本，并确保替换目标前先
  保存源过期时刻。
- RDB 保存会直接跳过已经到期但尚未被惰性回收的条目，避免其在重启后复活为
  永久 key。

## [1.15.0-rc3] - 2026-07-29

### Performance
- **压缩百万级 key 的固定元数据**。`entry` 不再为每个 key 保存 16 字节的
  Redis 类型字符串，改为 1 字节内部类型码；协议响应与 RDB/DUMP 格式仍在边界
  转换为标准 `string/hash/list/set/zset/stream` 名称，不改变兼容行为。
  `entry` 的 allocator size class 从 80 字节降到 64 字节，百万 key 理论节省
  约 15.3 MiB，并减少 GC 扫描负担。
- **按新布局重新标定租户内存计量**。Apple M2 / Go 1.26、10 万 string 实测：
  存活堆从 18,189,856 B 降到 16,589,840 B，每 key 固定开销从 133.9 B
  降到 117.9 B；账面计量与真实堆的比值由 0.80x 修正到 0.99x。
- 新增 `TestEntryMetadataStaysCompact`，防止后续字段变更让 `entry` 悄悄跨回
  80 字节 size class。
- 完成 2GB 常驻数据下的 `GOGC=50`、`GO_MEMORY_LIMIT_BYTES=3.5GiB`
  实测：全量热化后 RSS 从 rc2 默认 GC 的 3.98 GiB 降至约 3.00 GiB，
  降幅约 24.7%；但端到端 GET/SET 吞吐中位数下降约 48%～73%，P99 明显
  放大。因此该组合保留为内存优先档，不作为高吞吐默认值。
- 压测发现 RDB 退出快照的峰值问题：当前实现先按类型物化完整数据，再生成完整
  JSON 缓冲区；2GB 随机字符串数据的 Go 堆峰值达到约 5.6 GiB，证明
  `GO_MEMORY_LIMIT_BYTES` 是软目标而非硬上限。已记录为下一阶段流式快照优化项。
- 在停止 Colima、系统无新增 swap-out 的低负载环境下，用
  `GOGC=100`、`GO_MEMORY_LIMIT_BYTES=8GiB` 重测，并与同机 Redis 7.2.5
  对拍。官方默认 3-byte、P=16 口径下，QLite SET/GET 中位数为
  98.1 万/130.2 万 req/s，达到同机 Redis 的 65%/74%；2GB 热工作集下，
  QLite P=1 吞吐达到 Redis 的 80%～89%，P=16 GET 达到 95%～130%。
  相比 `GOGC=50 + 3.5GiB`，热化 RSS 增加 23.8%，但 GET/SET 吞吐提升
  3.2～4.5 倍，基数命令提升 8～10 倍。

## [1.15.0-rc2] - 2026-07-29

### Fixed
- **交集计数的空 key 不再掩盖后续类型错误**。性能优化最初在遇到空输入时立即
  返回 0，如果后面的 key 实际是 string 等错误类型，就漏掉了 Redis 应返回的
  `WRONGTYPE`。现在先校验完全部输入类型，再执行空集短路；真实 Redis 7.2.5
  差分测试覆盖 `SINTERCARD` 与 `ZINTERCARD` 两条路径。

### Performance
- **`SINTERCARD` / `ZINTERCARD` 不再物化完整交集**。两条命令只需要基数，
  现在选择成员最少的输入进行遍历，对其余输入做 O(1) 成员查询；达到 `LIMIT`
  立即停止。`ZINTERCARD` 也不再把每个 set/zset 复制成
  `map[string]float64`。常见的 8 个以内输入使用栈上空间，热路径零堆分配。

  Apple M2 单核、10 万成员 × 3 个输入、3 轮中位数：

  | 场景 | 旧物化路径 | 新计数路径 | 提速 | 每次分配 |
  |---|---:|---:|---:|---:|
  | `SINTERCARD` 完整交集 | 27.0ms | 17.2ms | 1.6x | 6.99MB / 532 次 → 0 |
  | `SINTERCARD LIMIT 10` | 47.1ms | 4.1µs | 约 11,600x | 6.99MB / 532 次 → 0 |
  | `SINTERCARD` 最小集合在末尾 | 38.9ms | 7.1µs | 约 5,500x | 6.99MB / 532 次 → 0 |
  | `ZINTERCARD LIMIT 10` | 97.6ms | 2.3µs | 约 43,300x | 17.48MB / 1306 次 → 0 |

- 新增 `bench_cardinality_test.go`，把旧物化算法与新只计数算法放在同一个
  benchmark 二进制内对比，持续监测耗时与分配回归。

## [1.15.0-rc1] - 2026-07-29

### Added
- **补齐 29 个数据类命令**，命令表从 175 条增至 204 条。分四组落地，每组都用
  差分测试（同样的命令分别发给真 Redis 7.2.5 与 qlite，逐字节比对）验收：

  - **字典序范围与零散命令**：`ZRANGEBYLEX` / `ZREVRANGEBYLEX` / `ZLEXCOUNT` /
    `ZREMRANGEBYLEX`、`SUBSTR`、`HSTRLEN`、`LPUSHX` / `RPUSHX`、`SINTERCARD`、`MOVE`
  - **有序集合的集合运算**：`ZUNION` / `ZINTER` / `ZDIFF` 及其 `*STORE` 形式、
    `ZINTERCARD`、`ZRANGESTORE`，支持 `WEIGHTS` / `AGGREGATE` / `WITHSCORES`
  - **多键与阻塞弹出**：`LMPOP` / `ZMPOP` / `BLMPOP` / `BZMPOP` / `BZPOPMIN` / `BZPOPMAX`
  - **位域与最长公共子序列**：`BITFIELD` / `BITFIELD_RO` / `LCS`

- **`BITFIELD`**。`OVERFLOW WRAP|SAT|FAIL` 是位置相关的——只影响其后的操作，
  一条命令里可以多次切换，放在末尾则对谁都不起作用。`FAIL` 下溢出的那一项
  返回 nil，其余项照常执行，不是整条命令失败。无符号最多 `u63`：返回值是
  有符号 64 位整数，`u64` 装不下。与 `SETBIT` 一样原地改值，保留 TTL。

- **`LCS`** 求最长公共子序列。`IDX` 报的是匹配段，从字符串末尾往前生成，
  所以结果天然倒序；`MINMATCHLEN` 只过滤列出的段，不影响 `len` 字段。
  O(n*m) 的时间与空间，两串长度之积超过 32M 直接报错而不是把内存吃干；
  DP 跑在租户锁之外，不会因为一次大 `LCS` 卡住整个租户。

- **`test/aof_replay_test.rb`**：打死进程（`kill -9`）后按 AOF 恢复，
  逐项比对状态，并直接检查 AOF 内容里不含 `LMPOP` / `BZPOPMIN` / `SPOP`
  这类结果不确定的命令名。与 `persistence_test.rb` 是两回事——那边测的是
  优雅停机后按 RDB 快照恢复，走不到重放这条路。

### Fixed
- **`LMPOP` / `ZMPOP` 曾被重复记进 AOF**：既记了改写后的确定形式，又被通用
  写路径原样记了一遍。重放时那条原样的 `LMPOP` 会再弹一次，且未必弹中同一个
  key——实测重启后 `l2` 从 `["z","w"]` 变成空、`z1` 少一个成员。

  根因是效果改写机制只能「替换」不能「取消」。补上 `effectNoop` 标记后，
  没弹出任何东西的调用不再留下记录，弹出了的则只留改写后的那一条。

- **参数个数错误的命令名大小写**。真 Redis 用的是注册名，一律小写，子命令
  写作 `parent|sub`（竖线，不是空格）；我们内部到处用大写，173 处全对不上。
  客户端库里按错误串做分支的并不少见，差一个大小写就会漏判。统一收口到
  `errWrongArgs`，未知子命令文案同样对齐（`ERR unknown subcommand 'x'. Try P HELP.`）。

  这类分歧一直没被发现，是因为过去的用例都在探「行为」，很少故意把参数写错。
  差分测试新增 `check_error_text` 专门盯它。

- **`PUBSUB` 的未知子命令错误把子命令名大写了**。Redis 是原样回显，
  `PUBSUB bogus` 该回 `'bogus'`。只测大写输入是发现不了的——大写进大写出，
  看着一切正常；差分测试补上了小写与混合大小写的用例。

- **补上 `CLIENT` / `CONFIG` / `COMMAND` / `PUBSUB` 的 `HELP` 子命令**。
  `OBJECT` / `SCRIPT` / `XGROUP` / `XINFO` 早就有，这四个漏了。

- **`XGROUP` / `XINFO` 先查 key 再认子命令**，把「参数个数错误」报成了
  「key 不存在」。`XGROUP DESTROY nokey` 在真 Redis 上报的是前者。
  子命令名与其参数个数现在都在碰 key 之前校验完。

### Performance
- **EVAL 大幅提速**。三处改动，每一处都是先 pprof 定位再动手，改完再量：

  进程内测量（只含每次调用的固定开销，不含网络）：

  | 脚本 | 原始 | 现在 | 提速 |
  |---|---:|---:|---:|
  | `return 1` | 94.8µs | 6.4µs | 14.7x |
  | 拼接 KEYS/ARGV | 99.4µs | 8.9µs | 11.1x |
  | 限流器（1 次 `redis.call`） | 157.0µs | 8.7µs | 18.0x |
  | 稍长的脚本 | 263.3µs | 20.8µs | 12.7x |

  端到端三方对拍（`redis-benchmark`，旧版二进制 / 新版 / 真 Redis 7.2.5 轮转，5 轮）：

  | 口径 | 旧版 vs Redis | 新版 vs Redis | 新版 / 旧版 |
  |---|---:|---:|---:|
  | 带流水线（`-P 16`，纯服务端 CPU） | 慢 7.6~10.8x | 慢 **1.6~1.9x** | 快 4.0~6.7x |
  | 不带流水线（往返时延占主导） | — | 慢 **约 1.25x** | — |

  两个口径都要说：不带流水线时往返时延盖住了大部分 CPU 差距，看起来只慢 1.25 倍；
  开了流水线把 CPU 成本暴露出来，真实差距是 1.6~1.9 倍。业务侧多数是前者，
  但后者才是服务端本身的差距。

  1. **缓存编译产物**。此前每次 `EVAL` 都要重新 `LoadString`，连 `EVALSHA`
     也不例外——SHA 只省了网络传输，没省编译。实测这一项占空脚本执行时间的
     **63%**（parse 30% + compile 32%）。`*lua.FunctionProto` 编译完只读，
     可以安全地被多个解释器共享，每次执行用 `NewFunctionFromProto` 绑定即可。

  2. **KEYS/ARGV 不再按默认容量建表**。gopher-lua 的 `NewTable()` 无条件
     预分配一个 32 槽切片**和**一个 32 桶 map，两个表每条 `EVAL` 各付一次，
     哪怕 KEYS/ARGV 是空的。改用 `CreateTable(len(items), 0)` 按需分配——
     这两个表纯粹是数组，字符串 map 一次都用不上。占了 39%。

  3. **归还解释器时不再无条件清 KEYS/ARGV**。每次执行开头都会重新赋值，
     清理的唯一作用是别让池里的解释器攥着一份大入参，所以改成只在入参
     超过 64 项时才清。那两次全局表写入占了近两成。

  剩下的差距主要是 gopher-lua 的解释器本身比 C Lua 慢，这是纯 Go 部署的
  既定代价。`context.WithTimeout` 每次建一个定时器还占约 10%，但那是死循环
  脚本不会永久占住租户锁的保证，不打算省。

- 新增 `internal/redis/bench_script_test.go`：脚本执行基准，脚本刻意写得短，
  这样量到的是每次调用的固定开销而不是脚本本身。以及三个盯着这次改动的用例：
  编译产物跨解释器共享时的并发安全（配合 `-race`）、语法错的脚本每次都要
  报错（缓存了失败结果，不能第二次拿着 nil proto 去 panic）、以及
  `TestScriptArgsDoNotLeakBetweenRuns`——不清 KEYS/ARGV 之后，入参绝不能
  串到下一个脚本；把赋值挪进条件分支这个变异会让它变红。

### Changed
- 测试用服务端的 stdout/stderr 不再丢进 `/dev/null`，改为落到
  `/tmp/qlite-test-server.log`。此前服务端 panic 在测试里只表现为一串
  「Connection refused」，堆栈无处可寻——这次排查 `errWrongArgs` 的无限递归
  就卡在这上面。

## [1.14.0-rc2] - 2026-07-29

### Fixed
- **APPEND 不再是平方级的**。string 的值从不可变的 `string` 换成可增长的
  `[]byte`，APPEND 由「每次复制整串」变成摊还 O(1)。

  实测追加出一个 1.6MB 的串：**7.87 秒 → 0.32 秒（快 24 倍）**，与 Redis 持平
  （此前慢 29 倍，且差距随串长继续拉大）。日志累积、缓冲拼接这类反复往同一个
  key 追加的用法直接受益，`SETRANGE` 的扩展路径同理。

  零拷贝靠两条不变式撑住，写在了 `entry.buf` 的注释里：**已有字节一经写入
  不可再改**（唯一的原地操作是 append，它只写 len 之后的位置，因此更早读到的
  切片始终有效），以及**一块 buffer 只能被一个 entry 引用**（COPY/RESTORE 必须
  复制，否则两边各自 append 会写到同一个下标上互相踩）。
  `TestStringBufferAliasing*` 专门盯这两条。

  SET 路径没有为此变慢：写入时借的是 value 字符串的底层内存而不是再拷一份
  （`cap` 严格等于 `len`，因此任何 append 都必然重新分配，绝不会写回字符串
  那块）。中途试过老实复制的版本，受控 A/B 显示 SET 慢 14%~45%——为了修
  APPEND 去拖慢 SET 是笔亏本买卖，故改成借用。

  存储成本改按 `cap` 计量：append 的容量倍增是真的占住内存，只记 `len` 会让
  反复追加的租户悄悄突破配额。

### Changed
- `TestAppendIsAmortizedConstant` 用「底层数组重新分配了几次」而不是墙钟耗时
  做判据。计时断言在有负载的机器上必然不稳（实测单独跑通过、与其他用例并发
  跑就超阈值），而重分配次数是确定的：摊还实现 32 次，每次复制整串的实现
  20000 次，差两个数量级，怎么都不会误判。



补齐 Stream 消费组、OBJECT、DUMP/RESTORE 与 RESP3，这四块做完后 Redis 6 的
主要能力面就没有空缺了。差分测试扩到 405 条，过程中又抓出三个既有缺陷，
其中两个是「不报错但结果是错的」。

### Added
- **Stream 消费组**：`XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER`、
  `XREADGROUP`、`XACK`、`XPENDING`、`XCLAIM`、`XAUTOCLAIM`、
  `XINFO STREAM|GROUPS|CONSUMERS`；同时补齐 `XREVRANGE` / `XDEL` / `XTRIM` /
  `XSETID` 与 `XADD` 的 `NOMKSTREAM` / `MAXLEN` / `MINID`。

  组游标、PEL 与消费者随 key 一起持久化和复制。这一点不做的后果是静默的：
  消费者重启后 PEL 为空、以为一切都已确认，那批未处理的消息再也没人管。

- **RESP3**：`HELLO 3` 协商，按连接记录协议版本。22 处类型差异全部是拿真实
  Redis 逐字节对拍出来的——map / set / double / push / verbatim / `_` 空值，
  以及带 `WITHSCORES` 时**嵌套层数**的变化（类型没变但结构变了，这处最容易漏）。

  实测确认了几个容易想当然的反例：`SISMEMBER` 与 `EXPIRE` 仍是整数不是布尔，
  `INCRBYFLOAT` 与 `GEODIST` 仍是 bulk string 不是 double，`SRANDMEMBER` 仍是
  数组不是 set。协商成功却发错类型比不支持 RESP3 更糟——客户端会直接解析失败，
  而不是干净地回落。

- **OBJECT** `ENCODING|REFCOUNT|IDLETIME|FREQ|HELP` 与 **DUMP / RESTORE**。

- 差分测试扩到 405 条，新增 Stream、消费组、OBJECT、DUMP/RESTORE 与 RESP3
  五组。RESP3 那组走裸 socket 比对**原始字节**：客户端库会把 map/set/double
  都还原成普通对象，类型差异在那一层已经看不见了，而类型正是 RESP3 的全部内容。

### Fixed
- **Stream 的字段顺序不再是随机的**。字段此前存在 `map[string]string` 里，
  Go 的 map 迭代顺序随机——同一条记录连续 `XRANGE` 六次会出现三种字段顺序。
  真实 Redis 保持插入顺序，按位置取字段的客户端会直接读错数据。改成扁平的
  保序切片。

- **`XADD *` 的自动 ID 不再导致主从分叉**。AOF 里原样记着 `XADD key *`，
  重放时按当时的时间重新生成 ID，主从的条目标识因此不同。现在固化成具体 ID
  再传播。

- **ID 比较从字符串改成数值**。`"10-0"` 与 `"9-0"` 的字典序和数值序恰好相反，
  按字符串比是静默错——`XRANGE st 2 10` 会漏掉或多出记录。

- **`ZPOPMIN` / `ZPOPMAX` 的分值不再以科学计数法输出**。上一轮修分值格式时
  漏掉了这条独立的输出路径。

- **`XREVRANGE key + -` 不再返回空数组**：内部把上界 `+`（全 1）加一时回绕成
  了 `0-0`，导致整个遍历一次都不执行。

### Changed
- Stream 条目的内存开销常量从 384B 重新标定到 80B（字段容器从 map 换成切片，
  原来那个数里绝大部分是 map 的桶开销），并把消费组的 PEL 与消费者计入配额
  ——一个长期不 ACK 的消费者会让 PEL 一直涨，不计量就是配额被悄悄突破。
- `XADD` 的内存增量改为增量计算。此前每次写都要前后各算一遍整条流的总大小，
  建一条 N 条记录的流是 O(N²)。

### Known gaps
- `XREAD` / `XREADGROUP` 的 `BLOCK` 接受参数但不阻塞。
- `DUMP` 载荷与真实 Redis 不互通（尾部结构一致，值的序列化是私有的）。
- `SMEMBERS` / `HGETALL` 的返回顺序与 Redis 不同（Redis 文档定义为「未指定」）。
- `OBJECT ENCODING` 返回的是 Redis 的编码名，但我们的内部结构不同；
  `XINFO STREAM` 的 radix-tree-* 两个字段同理，都是为兼容输出形状而折算的。

## [1.13.0-rc1] - 2026-07-29

补齐 Lua 脚本、GEO 与 SORT 三块能力，并引入与真实 Redis 的差分测试。
差分测试当场揪出四个「不报错但结果是错的」缺陷——其中两个不在本轮新功能里，
是既有代码带了很久的。

### Added
- **与真实 Redis 的差分测试**（`test/compat_test.rb`，213 条）。同一批命令
  分别打给 `redis-server` 7.2 与 qlite，逐条比对返回值（含错误文案）。

  加它是因为吃过亏：命令的边角语义靠记忆或读文档推断非常不可靠，而手抄
  期望值一旦抄错，测试反而会把错误固化下来。这轮里我手写的期望值错了三次
  （`BITCOUNT` 的 BIT 区间、`SORT` 的 `LIMIT -1 2`、分值格式），三次都是
  差分测试纠正的。没装 `redis-server` 时整套跳过并明确说明，不伪装成通过。

- **Lua 脚本**：`EVAL` / `EVALSHA` / `EVAL_RO` / `EVALSHA_RO` /
  `SCRIPT LOAD|EXISTS|FLUSH|HELP`，含 `redis.call` / `pcall` /
  `error_reply` / `status_reply` / `sha1hex` / `setresp`，以及 `cjson`。

  三个设计决定：

  1. **复制传播的是副作用，不是脚本**。脚本里每条写单独落 AOF，`EVAL`
     本身一个字都不落。因此脚本用 `TIME`、随机数决定写什么都不会主从分叉
     ——从节点只看到一串确定的写命令。实测：一个用 `TIME` 拼字符串的脚本，
     主从取到的值逐字一致；脚本内的 `SPOP` 被固化成 `SREM` 后传播，
     50 选 20 的随机弹出后两端成员集合完全相同。
  2. **脚本整体持事务屏障写锁，与 EXEC 同级**。Lua 最经典的用途就是原子的
     check-and-set，中途能被插入写入的话这类脚本会静默失效。去掉这把锁的
     变异测试显示：8 并发各 60 次自增，480 次只落地 402 次。
  3. **沙箱按白名单开库**。`os` / `io` / `debug` / `package` 一律不开，
     `base` 库里 `dofile` / `loadfile` / `load` / `require` 等能触到文件
     系统或绕过沙箱的也移除——这是多租户服务，脚本拿到 `io.open` 就等于
     拿到整台机器。

  脚本有 5 秒执行上限：执行期间攥着屏障写锁与 AOF 锁，一个 `while true do end`
  打不断就是把整个租户永久挂死。脚本内的阻塞命令（`BLPOP` 等）退化为非阻塞，
  同理。脚本缓存按租户隔离，一个租户的 `SCRIPT FLUSH` 不影响别人，
  `EVALSHA` 也不会命中别的租户加载的脚本。

- **GEO**：`GEOADD` / `GEOPOS` / `GEODIST` / `GEOHASH` / `GEOSEARCH` /
  `GEOSEARCHSTORE` / `GEORADIUS` / `GEORADIUSBYMEMBER` 及两个 `_RO` 变体。
  底层就是 zset、score 是 52 位 geohash，因此 `ZRANGE` / `ZREM` / TTL /
  淘汰 / 复制全部沿用现成机制。编码与 Redis 逐位一致（实测
  `ZSCORE Sicily Palermo` 两端同为 `3479099956230698`）。搜索按半径估算
  精度取中心格加 8 邻域，再用精确球面距离过滤，复杂度取决于命中格子里的
  成员数而非集合大小。

- **SORT** / **SORT_RO**：支持 `BY` / `LIMIT` / `GET` / `ASC|DESC` /
  `ALPHA` / `STORE`，`BY` 与 `GET` 均支持 `key*->field` 的 hash 模式。
  `SORT` 只在带 `STORE` 时才算写命令——静态标成写会让从节点拒掉一条本来
  合法的读命令，为此命令表新增了按参数判定的能力。

- **TIME** 命令。

### Fixed
- **分值不再以科学计数法输出**。`formatScore` 用的是 Go 的 `%g`，
  于是 `ZSCORE` 对 `1234567890` 返回 `"1.23456789e+09"`，客户端拿去当整数
  解析直接就崩。Redis 的规则是「能无损装进 int64 就按整数打」。
  `ZMSCORE` / `ZRANDMEMBER` / `ZSCAN` 三条输出路径此前各自绕开了统一的
  格式化函数，一并收口。

  这个缺陷被一条断言了错误行为的单测掩护着——测试写的就是
  `1234567890 → "1.23456789e+09"`，把 Go 的行为当成了 Redis 的行为。
  小数与科学计数的边界（`-0.000001` 用定点、`1e-7` 不补前导零）也一并对齐。

- **脚本内的随机写命令不再主从分叉**。效果改写机制此前只认 `*trackingConn`，
  脚本执行时命令写到的是另一种连接，类型断言静默失败——`SPOP` 照常返回结果，
  确定形式却没进 AOF。改成接口后两条路径都覆盖。

- **脚本内的阻塞命令不再真的阻塞**。判定依据是连接上的 `inMulti` 标记，
  而脚本没有连接上下文，于是 `getConnCtx` 返回空 ctx、判定落空。
  `BLPOP key 0` 在脚本里会攥着屏障写锁永久等下去。

### Known gaps
- `GEOSEARCHSTORE ... STOREDIST` 存的完整精度距离与 Redis 有约 1e-14 的
  相对误差（190 公里上差 2e-11 米）：Go 的 `math.Sin/Cos/Asin` 与 C 的
  libm 差 1 ULP。`GEODIST` 与 `WITHDIST` 输出到 4 位小数，看不出区别；
  主从一致性不受影响（两端跑同一份 Go 代码）。
- Lua 编译错误的具体措辞与 Redis 不同（两套语法分析器），错误码与
  `user_script:行号` 一致。
- `cjson` 是精简实现，不支持 `encode_sparse_array` 等调节项。

## [1.12.0-rc1] - 2026-07-29

补位图与基数统计两类命令，顺带修掉三个在写这轮测试时才暴露出来的缺陷——
其中两个属于「不报错但结果是错的」，比缺功能严重。

### Added
- **位图命令**：`SETBIT` / `GETBIT` / `BITCOUNT` / `BITPOS` / `BITOP`。
  与 Redis 一致，位图就是普通 string：`SET` 写的值 `GETBIT` 读得到，
  `SETBIT` 写的值 `GET` 也读得到。`BITCOUNT` / `BITPOS` 支持 `BYTE|BIT`
  单位与负数下标，`BITOP` 支持 `AND|OR|XOR|NOT`，短操作数按尾部补零参与
  运算，结果为空时按 Redis 语义删除目标 key。

  **已知代价**：Go 的 string 不可变，真的改动某一位时是 O(n) 复制。
  写路径因此一律先判断「值是否真的会变」，目标位已是该值时直接返回、
  零复制——按日打标、去重标记这类典型用法大量是重复置位，走的都是这条
  快路径。

- **HyperLogLog**：`PFADD` / `PFCOUNT` / `PFMERGE`，2^14 个寄存器，
  实测 5 万基数误差 2.09%、1000 基数 2.40%、100 基数 0%（小基数走线性
  计数修正）。`PFADD` 同样先只算「哪些寄存器要抬高」，稳态下不产生任何
  复制，避免每次 add 都 memcpy 16KB。

  **存储格式是 qlite 私有的，不与真实 Redis 的 HLL 二进制格式互通**：
  Redis 用 6 位打包加稀疏编码，兼容它要实现整套编码，而我们只做
  qlite↔qlite 复制，没有互通需求。代价是每个 HLL key 固定 16KB
  （Redis 稠密表 12KB）。跨实例迁移 HLL 需要按业务重建，不能直接搬。

### Fixed
- **原地改值不再抹掉 TTL**（`APPEND` / `SETRANGE` / `INCRBYFLOAT` /
  `SETBIT` / `PFADD` / `PFMERGE`）。此前所有 string 写都走同一个「顺手清
  TTL」的入口，于是 `SETEX` 出来的会话 key 被 `APPEND` 一下就永生了，
  且不报任何错。Redis 的规则是：整值替换（`SET` / `GETSET` / `MSET` /
  `BITOP`）清 TTL，原地改值保留——两类现在由 `setStringEntryUnsafe` 与
  `updateStringEntryUnsafe` 两个具名入口区分，调用点必须表态。
  期望值逐条对着真实 Redis 7.2 实测过。

- **复制流不再每 10 秒被自己掐断**。控制 API 的 `WriteTimeout: 10s` 对
  长连接同样生效，复制流每 10 秒断一次；快照导出与 AOF rewrite 也一样，
  等于给「数据集多大算正常」定了个隐藏上限，超了就静默失败。这四个耗时
  由数据量决定的接口现已整体豁免写超时。

- **断流后从位点续传，不再全量重引导**。此前从节点拿到任何流错误都会
  回到引导，而每次引导都会让主节点 rewrite 一遍 AOF、epoch 随之改变，
  形成「抖一下 → 全量重来 → rewrite → epoch 变了 → 再全量重来」的循环，
  数据量越大越难收敛。实测 45 秒持续写入，重引导次数从 4 次降到 1 次。
  只有主节点 rewrite 导致位点作废（409）才会重新引导。

  同时给重同步加了退避：引导之后一条增量都没应用上就又要重同步，说明
  重同步治不好这个病（例如某条增量恒定应用失败），此时必须退避——不然
  一个坏掉的从节点就能靠反复触发 rewrite 把主节点压垮。实测无退避时
  6 秒内重引导 290 次。

### Notes
- 新增 Go 单测：TTL 语义 11 例 + 内存记账 1 例、位图/HLL 覆盖、复制续传
  与退避各 1 例（后四者都做过变异验证，确认能抓住对应回归）。
- Ruby 端到端新增位图 19 项、HLL 8 项、TTL 语义 9 项。
- 全量回归：Go `-race` 全绿，Ruby 361 项全过，复制端到端 16 项全过。

## [1.11.0-rc1] - 2026-07-29

补运维完备性的三个缺口。性能长尾收益已不足 10%，这轮换方向。

### Added
- **`INFO` 输出真实指标**，七个分节（Server/Clients/Memory/Persistence/
  Stats/Replication/Keyspace），字段名沿用 Redis 约定，现成的监控采集器
  可直接解析；支持 `INFO <section>` 过滤。此前只回一行写死的
  `connected_clients:1`，监控无从下手。

  **所有指标都是当前租户视角，不是进程视角**——多租户下把全进程的
  keyspace 与内存暴露给单个租户既无意义也是信息泄露；进程级指标走
  控制 API（有 token 鉴权）。新增 `used_memory_ratio`，容量告警直接用。

- **过期与淘汰分开统计**（`expired_keys` / `evicted_keys`）。前者是业务
  预期内的，后者是配额不足的信号，混在一起会掩盖真正需要扩容的情况。
  三条回收路径（写命令惰性过期、读路径、后台抽样）都已计数。

- **从节点复制状态可观测**：`GET /api/v1/replication/status` 在从节点上
  返回 `linked` / `epoch` / `offset` / `applied_total` / `bootstraps` /
  `idle_seconds` / `uptime_seconds` / `last_error`。

  `idle_seconds` 是判读关键：`linked=true` 但 idle 持续增长说明流还连着
  却没有数据流动；`linked=false` 才是真断链。此前从节点上这个接口只报
  role，位点和错误都看不到——容灾方案没有可观测性等于半成品。

- **AOF 自动 rewrite**（`AOF_AUTO_REWRITE_BYTES`，默认 64MB）。此前只有
  手动端点，长跑必然涨到撑爆磁盘。

  触发需同时满足三个条件，缺一不可：超过绝对阈值、增量超过上次基线
  快照的规模、距上次 rewrite 超过 60 秒冷却。**冷却窗口是关键**：
  每次 rewrite 都是一次全量 RDB dump，写入猛时 AOF 会反复触顶——实测
  阈值设小时一分钟内触发 12 次，加冷却后降为 1 次。宁可让 AOF 暂时
  超出阈值，也不能让 rewrite 本身变成负载。

### Removed
- `RedisDB.CheckAndDeleteExpired`：读路径重构后已无调用点。

### 验证
运维完备性 e2e 全过（INFO 指标、过期/淘汰分离、自动 rewrite 把 3.6MB
压回 131KB、从节点状态字段完整）；复制 e2e 16 项、`-race`、
Ruby 119+62+102 全绿。

## [1.10.0-rc3] - 2026-07-29

第六轮定向优化：AOF 行序列化改手写。组提交消掉系统调用后，写路径剩余
成本的大头是 encoding/json 的反射编码。

### Changed
- **AOF 行序列化改为纯字节追加**，直接写进组提交缓冲：
  每条 378ns / 2 allocs → **140ns / 0 allocs**（微基准，2.7×）。
- **兼容性有双重护栏**：往返测试以标准库反序列化当裁判（覆盖引号、
  反斜杠、控制字符、HTML 敏感字符、中文/emoji、非法 UTF-8、负数）；
  纯 ASCII 快路径另与标准库**逐字节一致**。含转义的罕见字符串回退到
  encoding/json，行为与旧实现完全相同——重放、复制流、旧文件混排通吃。
- AppendRedis 去掉防御性的 args 克隆：序列化改为同步完成后不再持有引用。

### 效果（load 4~5）
- AOF everysec SET 管道：438k → **~490k（+12%）**；45 万行 AOF 逐行
  JSON 解析零失败
- 复制端到端 16 项重验全过；持久化 102 与 run_tests 119 全绿

剩余差距（490k vs 无 AOF 948k）主要在 aofMu 的按租户串行与条目构造，
属预期成本：AOF 语义要求单租户内执行顺序与落盘顺序一致。

## [1.10.0-rc2] - 2026-07-29

第五轮定向优化：AOF 组提交。此前开启 AOF 后每条写命令都要做一次
write() 系统调用并重建一次通知通道，把管道写入从 95 万压到 23 万——
这是持久化主节点与复制场景的最大单点损耗。

### Changed
- **AOF 追加改为组提交**（fsync=everysec/no）：appendEntry 只把字节追加进
  内存缓冲（快路径零系统调用），后台 flusher 以约 200µs 的微批窗口一次性
  落盘。单次 write() 摊销到整批命令；复制流的通知也从每条一次降为每批一次。
  额外延迟远小于 everysec 的持久化窗口与复制网络往返。
- **复制位点只在落盘后推进**：流式端点读的是文件，位点与文件字节严格一致；
  bootstrap 取位点前强制 flush，保证返回的位点可立即续读。
- **落盘失败是粘性错误**：一旦 write() 失败，后续写命令显式报错，
  而不是无声丢数据（部分写入会被丢弃，避免文件里留下半条 JSON）。
- **fsync=always 保持逐条直写 + Sync**，「返回即持久」的契约不变。
- Close 先落盘再摘文件句柄（否则停机丢最后一批）；Rewrite 直接丢弃
  pending——其效果已包含在刚落盘的快照里，落盘反而会污染新纪元。
- **SPOP/SRANDMEMBER 单个弹出改为 O(1)**：不再收集全量成员再选
  （大集合上单次弹出曾退化为 O(n)，吞吐仅为真实 Redis 的一半）。
  Go map 遍历起点随机，取首个即近似随机采样——Redis 自身的 dict
  桶级采样同样不保证均匀。

### 效果（load 4~5，交替实测）
| 场景 | rc1 | rc2 |
| --- | --- | --- |
| AOF everysec，SET 管道 | 231,125 | **438,293（1.9×）** |
| 同上 + 1 从节点 | 153,061 | **357,727（2.3×）** |
| 挂从开销 | -33.8% | **-18%** |
| SPOP | 84,587 | **~103,000（+22%）** |

复制端到端 16 项全过（改了 AOF 内核后重验），追平校验主从一致；
go test -race 与 Ruby 三套件全绿。

### 下一个候选（本轮未动）
AOF 路径剩余成本主要是每条一次的 JSON 序列化（reflect 编码 ≈1µs）。
换成手写序列化（保持完全相同的行格式）预计还有约一倍余量。

## [1.10.0-rc1] - 2026-07-29

### Added
一次性补齐 44 个常用命令，命令总数 86 → 130：

- **键**：PEXPIRE、EXPIREAT、PEXPIREAT、EXPIRETIME、PEXPIRETIME、PERSIST、
  RENAME、RENAMENX、COPY（含 REPLACE，深拷贝）、UNLINK、TOUCH、RANDOMKEY、
  FLUSHDB、FLUSHALL
- **字符串**：APPEND、STRLEN、GETRANGE、SETRANGE、GETDEL、GETEX、
  INCRBYFLOAT、MSETNX
- **哈希**：HMGET、HMSET、HLEN、HKEYS、HVALS、HEXISTS、HSETNX、
  HINCRBYFLOAT、HRANDFIELD、HSCAN
- **集合**：SINTER、SUNION、SDIFF 及 *STORE 变体、SPOP、SRANDMEMBER、
  SMOVE、SMISMEMBER、SSCAN
- **有序集合**：ZPOPMIN、ZPOPMAX、ZREMRANGEBYRANK、ZREMRANGEBYSCORE、
  ZMSCORE、ZRANDMEMBER、ZSCAN

### Fixed
- **EXPIRE/PEXPIRE 此前原样写入 AOF**，重放（重启或从节点）会以应用时刻
  重新起算 TTL，本该早已过期的 key 会复活。现统一归一化为 PEXPIREAT
  绝对时刻（GETEX 的 EX/PX 同理归一化为 PXAT）。

### 复制与重放正确性
- **SPOP 以确定性 SREM 进入 AOF/复制流**（记录实际弹出的成员）：随机弹出
  原样重放会让主从各弹各的，必然分叉。新增 trackingConn 的「有效命令」
  机制承载这类改写，事务路径同样生效。
- FLUSHDB/FLUSHALL 无法从参数列出受影响的 key，WATCH 失效走新增的
  touchAll（全量作废）。
- RENAME 结清 key 名长度差额的固定成本；COPY 深拷贝并全额计费；
  所有删除路径账面归零有测试看守。

### Known Limitations
- HSCAN/SSCAN/ZSCAN 为单批返回（游标恒 0）——SCAN 契约允许，容器大小
  受租户内存配额约束；HRANDFIELD/SRANDMEMBER/ZRANDMEMBER 正 count 的
  去重抽样为 O(n) 洗牌实现。
- 仍未支持：SETBIT/位图、PFADD/HyperLogLog、GEO、Stream 消费组、
  EVAL/脚本、SORT、OBJECT、DUMP/RESTORE。

## [1.9.0-rc1] - 2026-07-29

### Added
**热从节点复制（容灾）**。qlite↔qlite 私有协议，支持一主多从、异步复制。

设计上「AOF 文件即复制日志」：追加点是全部变更（数据命令、租户控制面、
淘汰 DEL）的唯一收口，文件字节偏移即位点，Rewrite 递增世代号（epoch）。
此前为 AOF 做的绝对时间改写（EX→PXAT、BLPOP→LPOP）让从节点在任意时刻
重放都语义正确。**主节点开启复制必须 AOF_ENABLED=true。**

- 主节点新增端点：`POST /api/v1/replication/bootstrap`（固化基线返回位点）、
  `GET /api/v1/replication/stream?epoch&offset`（NDJSON 长连接追尾 AOF，
  epoch 不符回 409 触发全量重同步）、`GET /api/v1/replication/status`、
  `POST /api/v1/replication/promote`（从转主）。
- 从节点：`REPLICA_OF=http://主控制API地址` + `MASTER_TOKEN` 启动。
  流程：bootstrap → 拉 RDB 快照 → 持续应用增量；断线指数退避重连续传；
  epoch 变更自动全量重同步；应用失败以重同步兜底。
- **淘汰以显式 DEL 传播**：LRU 抽样是随机的，主从各自淘汰必然分叉。
  主节点把每次淘汰记为 DEL 随流下发（先于触发它的写命令），从节点
  禁用本地配额与淘汰裁决。过期不传播——绝对时间戳两边确定性一致。
  淘汰 DEL 在 tenant 锁内收集、锁外落盘：Rewrite 持文件锁后会取
  tenant 读锁做快照，反向加锁即死锁。
- 从节点只读（写命令回 `READONLY ...`）；`ROLE`/`HELLO`/复制状态接口
  如实上报角色；promote 停拉流、固化本地快照、恢复可写。

### Fixed
- 日志中间件的 responseWriter 包装缺 `Flush` 透传，导致任何流式端点
  拿不到 `http.Flusher` 直接 500——复制流联调时抓出。

### 验证（真实双进程端到端，16 项全过）
快照传输（含 TTL）、增量流、只读拒写、**淘汰传播后主从 dbsize 与抽查值
一致**、持续写入不间断、rewrite 触发全量重同步、promote 转主可写。

### Known Limitations
- 异步复制：主节点宕机瞬间未流出的写入会丢（RPO≈网络延迟+fsync 间隔）。
- 全量重同步期间 bootstrap 会短暂阻塞主节点写入（Rewrite 临界区）。
- 无自动故障转移：promote 是手动/外部编排动作。

## [1.8.0-rc5] - 2026-07-29

第四轮定向优化：存储层合并为单表。此前一个 key 分散在 4~7 张 map 里
（类型表、按类型的值表、TTL 表、迭代下标表）加两条平行切片，一次 SET
覆盖要做 8~10 次 map 操作，且全部发生在租户写锁内。

### Changed
- **keyspace 合并为 `map[string]*entry`**：类型、值、过期时刻、迭代下标、
  LRU 时钟集中在一个条目里，一次查找拿到全部状态，字段原地修改。
  类型名保留 interned 字符串（比较走指针快路径，30 处调用点零转换）；
  过期时刻改存 UnixNano。
- **SET 覆盖改为原地写**：不再「删旧建新」，省掉一次堆分配、若干 map 写
  与迭代索引的摘除重挂；账务与删旧建新严格等价（零余额测试看守）。
- **新增 ttlKeys 索引**（Redis 的独立 expires 字典同理）：后台过期回收器
  只在带 TTL 的条目里抽样，低 TTL 密度的 keyspace 不再被 O(N) 扫描。
- **持久化零改动**：访问器在边界上合成/还原旧的按类型分表格式，
  RDB 实现完全不感知本次重构。
- **TTL/PTTL 舍入对齐 Redis**：TTL 按毫秒四舍五入到秒——旧实现向下截断，
  `SETEX 50` 后立刻 TTL 返回 49；且 macOS 墙钟仅微秒精度，本次改造后
  一度在 49/50 间抖动。现在与 Redis 一致返回 50（行为变更，属修正）。

### 效果（allocs 确定性；ns/op 于 load 11~22 测得）
- dispatch SET：~800 → **~280 ns/op**（3×），allocs 3 → 2（覆盖不再建条目）
- dispatch SET 并发：~650-900 → **~470 ns/op**
- dispatch GET：~300 → ~175 ns/op；GET 并发稳定 172 ns/op
- **与真实 Redis 交替对比：管道 SET 0.94x、管道 GET 0.95x**（此前 0.61/0.83），
  单命令与数据结构类 0.75~0.94x
- go test -race 全绿；Ruby 四套件 119+38+62+102 全通过；
  内存零余额与随机操作账务测试全部通过

## [1.8.0-rc4] - 2026-07-29

第三轮定向优化：事务屏障读侧分片。上一轮后火焰图 top1 是 RWMutex 读者
计数的原子操作（12.3%）——每条命令都要对 txMu 与 tenant.mu 各做一对
RLock/RUnlock，8 核同时打一个租户时，同一个 readerCount 缓存行在核间弹跳。

### Changed
- **事务屏障 txMu 改为读侧分片（txBarrier）**。普通命令按连接序号固定映射
  到 8 片中的一片、只锁自己那片（各片补齐到 128B 独占缓存行）；EXEC 按
  固定升序锁全部分片。互斥语义与单把 RWMutex 完全等价：读者持任意一片
  期间写者必然阻塞。锁序不变，未引入新的嵌套。
- 阻塞命令固定用 0 号片：频率低，且读者持任意一片都与 EXEC 正确互斥。

### 效果（8 核并发，load ~7）
- dispatch GET 并发：~360-470 → **~169 ns/op**，三轮方差 ±0.5%（竞争消失）
- dispatch SET 并发：~1766-3136 → **~650 ns/op**
- 单核 GET ~148 ns/op，8 核 169 ns/op → 接近线性伸缩
- 语义看守：事务原子性压力测试、阻塞命令全套、-race 全绿；
  Ruby 四套件 119+38+62+102 全通过

### 新增测试
- txBarrier 专项：写者与任意片读者互斥、并发写者不死锁、任意 hint 映射合法

### 下一个热点（本轮未动）
剩余的 Int32.Add（13.4%）已换了来源：tenant.mu（keyspace 锁）的读者计数。
对它做同样的读侧分片会让每条写命令多付 8 次加锁（写者需锁全片），
且 tenant.mu 的直接使用点遍布所有命令实现（100+ 处），属大改动，单独立项。

## [1.8.0-rc3] - 2026-07-29

第二轮定向优化：分配瘦身。上一轮之后火焰图的最大项变成 GC
（madvise 23% + mallocgc 12%），驱动它的是 dispatch 每条命令的 4~5 次堆分配。

### Changed
- **命令名零分配解析。** 已知命令经栈上缓冲大写化后，映射到命令表内共享的
  常量字符串（map 以 string(buf) 形式查找，编译器不分配）；返回的常量可被
  AOF、事务队列长期持有。未知命令才走分配路径——反正马上要报错。
- **参数切片按连接复用。** 每条命令开头清掉上一条的残留引用后复用同一块
  缓冲。安全前提有二且都已成立：同一连接的 dispatch 串行（redcon 读循环与
  订阅循环皆然）；无任何消费方保存切片本身——AOF 与事务入队均克隆。
  偶发超大 MSET 撑大的缓冲会被放弃，不让单条连接永久占用。
- **trackingConn 从连接上下文复用**，每条命令重置字段即可，省一次堆分配。

### 效果
- 每命令堆分配（确定性指标，与负载无关）：GET 4 → **1**，SET 5 → **2**
  ——剩下的是 key/value 拷贝本身，它们要进存储，省不掉。
- GC 采样占比：madvise 23.4% → 8.3%，mallocgc 掉出 top10。
- dispatch GET 约 317 ns/op、SET 约 970 ns/op（测量期间负载恰好回落，
  ns/op 的改善含环境因素；allocs 与采样占比不含）。
- 语义零变化：go test -race 全绿，Ruby 四套件 119+38+62+102 全通过。

### 下一个热点（本轮未动）
优化后 top1 变为 RWMutex 读锁的 readerCount 原子操作（12.3%）与调度等待
——多连接打同一租户时，txMu/tenant.mu 两把读锁的缓存行弹跳。
消除它需要锁分片或 per-key 并发结构，属架构级改动，单独立项。

## [1.8.0-rc2] - 2026-07-29

按 pprof 采样做的第一轮定向性能优化。热点不是猜的：先给完整 dispatch
路径建基准并采样，`time.Now` 合计占 34.2% 的样本，命令表与连接上下文的
重复查找占 7%。四处修改全部对着采样数据：

### Changed
- **删除连接上下文里只写不读的 lastUsed 打点。** getConnCtx 每次调用都取一次
  time.Now 打观测时间戳，而 dispatch 一条命令要经过它 4~6 次——这个字段却
  从未被任何逻辑消费。这是 time.Now 占比的最大来源。
- **过期检查改为惰性取时。** 先查 TTL 表，有记录才调 time.Now；绝大多数 key
  没有 TTL，单 key 路径（GET/SET/HGET 等 10 处）从此免掉一次取时。
  批量遍历（KEYS/SCAN/MGET）保持共享一次取时不变。
- **dispatch 只查一次命令表、只取一次连接上下文。** 此前 isWriteCommand /
  touchAccessed / invalidateWatchers 各查一遍 commandTable，getSelectedDB
  在写路径被调三遍；现在查找结果沿路传递，副作用处理合并进 afterWrite。
- **WATCH 注册表加零监视快路径。** 每条成功的写命令都要通知注册表让相关
  事务作废，此前无人 WATCH 时也要拿一次互斥锁；现在先读一个原子计数，
  没人监视就直接返回。
- SET 不带过期选项时不再取当前时间（parseSetOptions 惰性化）。

### 效果（同机对比；机器负载 25+，绝对值仅供参考，采样占比与负载无关）
- time.Now 采样占比：34.2% → 11.8%
- dispatch GET：约 2070 → 约 850 ns/op（本机高负载下的中位）
- 语义零变化：全部 Go 测试（-race）与 Ruby 三套件通过

### 后续候选（本轮未动）
- 单 key 多张 map（keys/typed/ttl/orderPos）合并为单表：mapaccess 仍占 12%，
  但属于存储层重构，收益与风险都大，单独立项
- GET 路径的 []byte→string 转换（4 allocs/op 的主体）

## [1.8.0-rc1] - 2026-07-28

补齐客户端与运维工具在握手、探测阶段依赖的内省类命令。

### Fixed
- **`ECHO` 缺失导致 `redis-cli --pipe` 完全不可用。** `--pipe` 在数据末尾发一条
  `ECHO` 作为完成哨兵，服务端回 `ERR unknown command 'ECHO'` 后客户端会等到
  30 秒超时才退出，批量导入这条最常用的运维路径因此是坏的。

  这个问题此前一直藏在噪音里：早期用 `--pipe` 灌 30 万 key 时输出里就有
  `errors: 2`，当时被当成无关噪音；直到用 `--pipe` 写淘汰测试数据时发现
  一条都没落库，才定位到根因。

  修复后实测：5 万条导入从「30 秒超时 + errors: 2」变为「1 秒 + errors: 0」，
  全部落库。

### Added
- `ECHO`
- `HELLO`：**认证前可用**（客户端靠它协商协议版本）。本服务只支持 RESP2，
  请求更高版本时按 Redis 约定返回 `NOPROTO`——回 `unknown command` 会让
  部分客户端当成致命错误，而不是回落到 RESP2。
- `CLIENT`：`ID` / `GETNAME` / `SETNAME` / `SETINFO` / `INFO`。
  `SETINFO` 是 go-redis 等客户端建连时上报库名与版本用的，缺失会让每次
  连接都在日志里刷一条错误。
- `CONFIG GET`：返回的是**当前租户的真实状态**（`maxmemory`、
  `maxmemory-policy`、`appendonly`、`databases`），不是编造的占位值。
  修复前 `redis-benchmark` 每次启动都报 `Could not fetch server CONFIG`。
- `COMMAND`：`COUNT` / `INFO` / `DOCS`。`INFO` 的 arity 与 flags 取自
  命令元信息表，与真实的参数校验同源。

### Changed
- **`CONFIG SET` 明确返回错误而不是假装成功。** 本服务的配额与淘汰策略是
  按租户通过 REST 控制 API 下发的，没有全局可写配置项。假装成功会让调用方
  以为参数已生效，比直接报错糟糕得多。
- `.gitignore` 补上 `qlite-redis-linux`（原规则只忽略了 `-amd64` 那个名字）。
- 格式化 `internal/api/logging.go`（自 v1.0.1-rc1 起残留的一处对齐）。

## [1.7.0-rc2] - 2026-07-28

### Removed
- 删除 5 个零调用点且会自死锁的导出方法：`TenantStore.CheckMemory`、
  `AddMemory`、`SubMemory`、`RedisDB.GetKeyType`、`IsKeyExpired`。

  这几个方法内部自行获取 tenant 锁，而所有命令处理器都是在**已持有该锁**的
  情况下工作。Go 的 RWMutex 不可重入，因此一旦按注释暗示的方式使用
  （`CheckMemory` 的注释写的是「写操作前调用」），就会立刻自死锁。
  它们不只是死代码，是留在代码里的陷阱。

  `CheckMemory` 还有第二层问题：真正的配额闸门是 `hasRoomUnsafe`，它在持锁
  上下文内工作并会触发淘汰。误用 `CheckMemory` 只判上限不淘汰，在
  `allkeys-lru` 策略下会返回本不该出现的 OOM 错误。

- 删除 3 个零使用的哨兵错误：`ErrAuthRequired`、`ErrInvalidPassword`
  （认证失败直接回 RESP 错误文案）、`ErrMemoryLimit`（随 `CheckMemory` 一同移除）。

### Changed
- 在 `usedBytes` 字段旁写明加锁约定，说明为何不应再为它添加「内部自行加锁」
  的辅助方法，避免同类陷阱被重新引入。

## [1.7.0-rc1] - 2026-07-28

### Changed
- **行为变更：`memory_limit_bytes` 的含义已修正为「存活堆字节数」。**
  此前它只统计 key 与 value 的原始字节，完全没有计入 Go 的容器开销——
  一个 string key 会同时被 3 个 map 和 2 个切片引用，每处都要付 map 桶、
  string header 的代价。实测账面数字仅为真实占用的 1/1.8 到 1/6.2，
  配额与淘汰策略因此形同虚设：上限设 64 MB 时真实占用早已冲过 150 MB。

  各类型的开销系数改为实测标定（见 `internal/redis/memsize.go`）：

  | 类型 | 单条容器开销 | 修正前账面倍数 | 修正后 |
  |------|------|------|------|
  | string | 160 B/key | 1.89x | 1.02x |
  | string + TTL | 额外 64 B | 2.45x | 1.01x |
  | hash 字段 | 72 B | 2.78x | 1.01x |
  | list 元素 | 24 B | 1.81x | 1.00x |
  | set 成员 | 56 B | 3.17x | 0.96x |
  | zset 成员 | 112 B | 4.26x | 1.01x |
  | stream 条目 | 384 B | 6.20x | 0.97x |

  **影响**：同一个 `memory_limit_bytes` 现在能存的数据量约为原先的 1/2 到 1/6
  （取决于类型）。当前没有线上租户，因此选择在此刻修正而非叠加兼容层——
  越晚改，依赖旧数字的地方越多。按数据量规划容量时需重新标定套餐档位。

### Added
- 新增 `GO_MEMORY_LIMIT_BYTES` 配置，为进程设置 Go 软内存上限（GOMEMLIMIT）。
  账面贴合的是存活堆，而进程 RSS 通常是存活堆的约 2 倍（`GOGC=100` 会让堆
  长到存活量两倍才回收，且空闲页不会立刻归还操作系统）。设置该项后，运行时
  会在接近上限时加大回收力度，把内存压力转成 CPU 开销而不是被 OOM killer 杀掉。
  容量规划建议：所有租户配额之和不超过该值的一半。
- 新增 `TestMeasureMemoryOverhead`：用 `runtime.ReadMemStats` 实测各类型的
  真实开销并输出标定表，同时作为回归护栏——偏差超过 1.5 倍即失败。
- 新增 `List.Each`，免分配遍历列表，用于内存计量求和。

### Fixed
- **修复内存计量的不对称漂移。** 集合类型建 key 时漏记了 key 自身的固定成本，
  删除时却照退，账面持续偏低；Stream 反向偏高。`if usedBytes < 0 { = 0 }`
  的兜底把负向漂移掩盖了，因此一直没被发现。

  收费点收敛到四个关口：`setKeyTypeUnsafe`（建 key）、`setTTLUnsafe` /
  `clearTTLUnsafe`（TTL）、`deleteKeyUnsafe` 与 `dropEmptyCollectionUnsafe`
  （退款）。命令实现只负责值的增量，全部经由 `memsize.go` 的统一口径函数。
- TTL 记录的开销此前完全没有计入账面，现按 64 B/条计入。
- 配额预检此前不含新建 key 的固定成本，写入可绕过上限；现由
  `newKeyBaseCharge` 补上。

### Testing
- 新增 `TestMemoryAccountingReturnsToZero`：17 组「建立 → 全删」用例，
  覆盖各类型及覆盖写、部分删除、LTRIM/LREM/LSET/LMOVE、多逻辑库混用，
  断言账面精确归零，并在中间态核对账面与逐 key 估算之和一致。
- 新增 `TestMemoryAccountingRandomOpsReturnToZero`：4000 步随机操作序列，
  固定种子可复现，每 200 步核对一次以缩小定位区间。

## [1.6.0-rc1] - 2026-07-28

### Added
- **内存淘汰策略** `maxmemory_policy`，取值与 Redis 的 maxmemory-policy 一致：
  `noeviction`（默认）、`allkeys-lru`、`volatile-lru`、`allkeys-random`、
  `volatile-random`、`volatile-ttl`。可在创建租户时指定，也可通过
  `PATCH /api/v1/tenants/:id` 修改，随 RDB 快照持久化。
  **默认保持 `noeviction`，行为与本版之前完全一致。**
- 租户统计新增 `maxmemory_policy` 与 `evicted_keys`。后者持续增长即说明配额
  偏紧，是判断「该扩容还是该改策略」的直接依据。

### Fixed
- **阻塞命令存在丢唤醒**。上一版的注释声称「判空与注册在同一个临界区内」，
  实际 `attempt()` 在返回前就释放了 tenant 锁，注册是第二次加锁完成的。
  恰好落在这段缝隙里的 `RPUSH` 看不到等待者，客户端会一直等到超时——
  数据已经到了却收不到。缝隙极窄，前几轮测试都没撞上；加入淘汰策略后
  `-race` 下的时序变化把它暴露出来。现由 `attempt` 在同一次持锁内完成登记。

### Changed
- 各写命令的内存限额判断统一收敛为 `hasRoomUnsafe(delta)`。此前一度把淘汰
  钩子挂在 dispatch 上，测试立刻暴露两个问题：事务与阻塞命令直接走
  `routeCommand`，会整片绕过淘汰；且只把内存降到上限以内并不够——硬前置检查
  要求腾出的是「够放下本次写入」的空间。现在 11 处判断走同一入口，
  事务、阻塞命令、AOF 重放自动覆盖。

### Known Limitations
- 淘汰采用抽样近似（样本数 5），不保证淘汰绝对最冷的 key。精确 LRU 需要在
  每次访问时移动链表节点，代价会压在读路径上；Redis 同样选择抽样。
- LRU 访问时间的时钟精度为 0.1 秒。
- 未实现 `allkeys-lfu` / `volatile-lfu`，传入会返回 400 而不是静默降级。
- **内存计量仍按逻辑字节数统计，实际 RSS 约为其 3.6 倍。** 也就是说
  `memory_limit_bytes` 目前不等于宿主机上的真实占用，按它规划容量会在
  预期的四分之一处 OOM。这一项将单独修正。

## [1.5.0-rc1] - 2026-07-28

补上阻塞命令，队列场景的最后一块拼图。

### Added
- 阻塞命令：`BLPOP`、`BRPOP`、`BLMOVE`、`BRPOPLPUSH`。
  超时参数支持小数秒，0 表示无限等待；超时返回空数组（`*-1`）。
  多 key 时按参数顺序取第一个非空列表；等待队列按 FIFO 唤醒。

### Fixed
本项为新增能力，以下是实现中特意规避的三类陷阱，均有对应用例长期看守：

- **等待期间不持有任何锁**。若阻塞时握着事务屏障读锁，同租户的任何 `EXEC`
  都会被卡到 `BLPOP` 超时为止——一个空队列的消费者足以让整个租户的事务停摆。
- **「判空」与「注册等待者」在同一临界区内完成**。两者之间若有缝隙，
  恰好落在缝隙里的 `RPUSH` 不会唤醒任何人，客户端会一直等到超时：
  数据已经到了却收不到，属于静默故障。
- **AOF 记录改写成非阻塞形式**。原样记下 `BLPOP`，重放时会在空列表上
  无限等待，服务直接起不来。成功的 `BLPOP` 记为 `LPOP`，
  `BLMOVE` / `BRPOPLPUSH` 记为 `LMOVE`。

### Changed
- `MULTI` 内的阻塞命令退化成非阻塞版本，与 Redis 一致。
- 停机时唤醒所有被阻塞的客户端，否则优雅停机要等到每个 `BLPOP` 各自超时。

### Known Limitations
- FIFO 是尽力而为：被唤醒的等待者仍可能被同一时刻的非阻塞 `LPOP` 抢先，
  这时它会继续等待下一次唤醒。
- 内存计量仍按逻辑字节数统计，实际 RSS 约为其 3.6 倍，且没有淘汰策略。
- `EVAL` / RESP3 / Stream 消费组仍未实现。

## [1.4.0-rc1] - 2026-07-28

补上事务，并把列表这个最后的性能地雷拆掉。

### Added
- **事务**：`MULTI` / `EXEC` / `DISCARD` / `WATCH` / `UNWATCH`。
  原子性由租户级事务屏障保证——普通命令持读锁、EXEC 持写锁，
  事务内的命令之间不会插入其他连接的命令。
- 列表补齐命令：`LINDEX`、`LSET`、`LTRIM`、`LREM`、`LINSERT`、`LPOS`、
  `RPOPLPUSH`、`LMOVE`，以及 `LPOP` / `RPOP` 的 count 参数。
- 新增 `commands.go` 命令元信息表，集中登记参数个数范围、是否写命令、
  受影响的 key 位置。
- 新增 `test/feature_test.rb`（46 条）功能端到端套件，与 P0 套件共用报告器。

### Performance
**列表**：底层从 `[]string` 换成环形缓冲双端队列。

| 操作 | 改造前 | 改造后 | 倍数 |
| --- | --- | --- | --- |
| `LPUSH`（10 万元素） | 2,705,708 ns | 79.07 ns | 3.4 万× |
| `LPUSH`（1 万元素） | 169,809 ns | 86.85 ns | 1955× |
| 队列 churn（压一弹一） | — | 138.4 ns，0 allocs/op | — |

两个规模耗时基本持平，符合 O(1) 摊还；churn 场景零分配。

事务屏障的开销经同条件 A/B 对比落在测量噪声以内（`ConcurrentGET`
有屏障 211~250 ns、无屏障 196~295 ns，两组重叠）。

> 说明：本文件中的基准数值均在机器空闲时采集。持续跑测试会让绝对值
> 明显抬高（实测负载 50+ 时同一基准可劣化 6 倍），横向比较请在同一轮内进行。

### Fixed
- 列表 `LPOP` 此前用 `list[1:]` 前移切片，底层数组不释放，被弹出的字符串
  一直被数组槽位引用——队列场景下内存只涨不落。现在弹出时清空槽位，
  并在元素数远小于容量时收缩数组。

### Changed
- `isWriteCommand` 改由命令表推导，不再单独维护 `writeCommands` 集合。
  新增命令时必须在 `commandTable` 登记，否则无法用于事务，也不会计入
  TPS 与 AOF；`TestCommandTableMatchesRouter` 会解析路由代码校验一致性。

### Known Limitations
- `WATCH` 的失效判定按命令声明的 key 位置进行，可能过度失效：例如
  `SET k v NX` 未满足条件时并未真的改动 k，但仍会让监视 k 的事务作废。
  客户端多重试一次即可，方向是安全的。
- 事务内不允许订阅类命令。
- `EVAL` / 阻塞命令 / RESP3 / Stream 消费组仍未实现。
- 内存计量仍按逻辑字节数统计，实际 RSS 约为其 3.6 倍，且没有淘汰策略。

## [1.3.0-rc1] - 2026-07-28

本版聚焦并发与数据结构。P0 修的是「结果是错的」，本版修的是「结果是对的但慢到
不能用」——两类问题在监控上都不报错，区别只在于后者会随数据量增长突然爆发。

### Added
- 有序集合补齐命令：`ZSCORE`、`ZINCRBY`、`ZRANK`、`ZREVRANK`、`ZREVRANGE`、
  `ZRANGEBYSCORE`、`ZREVRANGEBYSCORE`、`ZCOUNT`；`ZRANGE` 支持 `REV`，
  `ZRANGEBYSCORE` 支持 `LIMIT` 与 `WITHSCORES`。区间端点支持 `-inf`、`+inf`
  与 `(` 开区间。
- 安全阈值四项环境变量（见 1.2.0-rc1）之外，新增后台过期回收器，取代
  每租户一个清理 goroutine 的旧实现。
- 新增长期留仓的并发与复杂度基准 `bench_concurrency_test.go`，用于发现性能回归。

### Performance
实测环境 Apple M2，`go test ./internal/redis -bench`。

**有序集合**：`SortedSet` 从 `map[string]float64` 换成 dict + btree 双索引，
`ZRANGE` 不再每次全量排序。

| 操作 | 改造前 | 改造后 | 倍数 |
| --- | --- | --- | --- |
| `ZRANGE z 0 0`（10 万成员） | 33,054,807 ns | 155.3 ns | 21 万× |
| `ZRANGE z 0 0`（1 万成员） | 2,217,540 ns | 139.4 ns | 1.6 万× |

33 毫秒的单次开销还只是表象，真正的问题是这段时间一直占着租户读锁。

**并发**：改造前加核只会更慢，三处「本不该独占却拿了独占锁」是主因。

| 基准 | 改造前 1 核 / 8 核 | 改造后 1 核 / 8 核 | 8 核提升 |
| --- | --- | --- | --- |
| `ConcurrentGET` | 211.9 / 411.4 ns | 118.2 / 146.7 ns | 2.80× |
| `ConcurrentSET` | 802.3 / 1352 ns | 402.3 / 537.8 ns | 2.51× |
| `ConcurrentMixed` | 520.8 / 522.4 ns | 156.8 / 245.9 ns | 2.12× |
| `ConcurrentGETWithTTL` | 181.9 / 407.8 ns | 127.8 / 139.7 ns | 2.92× |
| `ManyTenantsIdle`（500 租户） | 242.1 / 238.2 ns | 95.3 / 86.7 ns | 2.75× |

具体改动：
- 限流计数从「租户写锁保护两个整数」改为单次 CAS 的无锁计数器，配额改为原子量。
  此前每条命令（含只读命令）都要抢一次全租户写锁，RWMutex 的读路径完全失效。
- 只读命令不再为了删除过期 key 而获取写锁，改为读锁内判断 + 后台回收。
- 过期清理从「每租户一个 goroutine + 每秒全量扫描」改为单 goroutine 轮询 +
  Redis 式抽样（每轮 20 个 key，过期比例超 25% 再来一轮，最多 16 轮），
  单次持锁工作量与 keyspace 大小无关。
- 开启 AOF 时不再用一把全局锁把所有租户的写命令串起来。原来的单锁拆成三层：
  顺序屏障（控制面写锁 / 数据面读锁，保证 `tenant_create` 先于该租户的数据命令）、
  租户级顺序锁（保证单租户落盘顺序与内存变更顺序一致）、文件写锁
  （只保护 write 系统调用，JSON 编码移出临界区）。

### Fixed
- 有序集合范围查询把「还没进入区间」与「已越过区间」当成同一种情况直接停止
  迭代，导致 `(3` 这类开区间下界一个成员都取不到。该问题由新增的对拍测试发现。
- `ZADD` 改为先整体解析再写入，此前任意一个分值非法都会留下部分写入。
- 集合被删空时同步回收 TTL 记录（见 1.2.0-rc1）。

### Changed
- **行为变更**：只读命令不再顺手删除过期 key。对外表现不变（仍返回「不存在」），
  但过期 key 占用的内存改由后台回收器归还，存在最长约百毫秒级的滞后。
- `github.com/tidwall/btree` 从间接依赖提升为直接依赖。
- 每个逻辑库新增一份 key 迭代索引（见 1.2.0-rc1），每 key 约 24 字节。

### Known Limitations
- 写命令仍在租户级写锁上串行。单租户 8 核约 186 万写/秒，已远高于当前 TCP
  层能喂进来的量（管道化约 30 万/秒），因此暂未做 keyspace 分片。
- `LPUSH` 到长列表仍是 O(N)：10 万元素的列表单次 `LPUSH` 约 2.7 毫秒，
  底层是 `[]string` 整体拷贝，需要换成双端结构。
- `MULTI` / `EVAL` / 阻塞命令 / RESP3 / Stream 消费组仍未实现。

## [1.2.0-rc1] - 2026-07-28

修复五类阻断级缺陷。它们的共同特征是**静默返回错误结果**：服务不报错、
指标正常，但数据已经错了。升级前请阅读「行为变更」一节。

### Added
- `SET` 支持完整的过期与条件选项：`EX` / `PX` / `EXAT` / `PXAT` / `KEEPTTL` /
  `NX` / `XX`（Redis 6.0）与 `GET`（Redis 6.2）。
- 新增 `SETNX`、`SETEX`、`PSETEX`、`GETSET` 四个命令。
- `SCAN` 支持 `MATCH` / `COUNT` / `TYPE` 三个可选参数。
- 安全阈值支持环境变量配置：`MAX_CONN_PER_IP`、`UNAUTH_CMD_PER_SEC`、
  `AUTH_MAX_FAILURES`、`AUTH_LOCKOUT_SECONDS`。
- 新增 P0 缺陷端到端回归套件 `test/p0_regression_test.rb`，输出 JSON +
  Markdown 双格式报告。

### Fixed
- **`SET` 的选项被静默丢弃**。`SET key val NX EX 30` 此前永远返回 OK 并覆盖
  已有值，分布式锁的互斥性完全不成立；所有带 TTL 的写入退化成永久 key，
  缓存永不过期。
- **类型混淆不报错**。`INCR` 对 list/hash 执行会把整个值覆盖成计数器字符串，
  数据无声丢失；`GET` 读到非 string 返回 nil，客户端会当作缓存未命中而回源。
  现统一返回标准 `WRONGTYPE Operation against a key holding the wrong kind of value`。
- **Pub/Sub 消息完全无法投递**。redcon 只在连接自身的读循环里 flush 写缓冲，
  订阅端只要不主动发命令就永远收不到消息，而 `PUBLISH` 仍如实返回接收者数量。
  现将订阅连接从读循环接管，出站帧经有界队列由专用 goroutine 顺序写出。
- **`SCAN` 无视游标与 COUNT**，一次性返回整个 keyspace（实测 3005 个 key 的
  租户单次调用即返回全部）。现按游标分批返回。
- **`KEYS` / `SCAN` 的模式匹配只支持前缀星号**，`sk:*1`、`sk:?`、`sk:[1-3]`
  全部退化成字面量比较。现支持完整 glob：`*`、`?`、`[abc]`、`[^abc]`、
  `[a-z]` 与反斜杠转义。
- **每 IP 限速默认值过严**，单 IP 50 连接、未认证命令 20 次/秒，连接池重连
  风暴或 NAT 后多实例共用出口 IP 会被整片拒绝（实测 `redis-benchmark -c 40`
  无法建连）。默认值放宽并支持配置。
- 已认证连接的 `PING` / `SELECT` 不再计入「未认证命令」限速，避免误伤心跳。
- AOF 追加前把相对过期时间改写成绝对 `PXAT`：此前重放以重启时刻重新计时，
  已过期的 key 会复活并重新获得完整 TTL。
- 集合被删空时同步回收 TTL 记录，此前 `db.ttl` 中的条目会永久残留（内存泄漏）。
- `INCR` 系列补上 Redis 的整数溢出检测，不再静默回绕。
- 移除 `handleCommand` 中一段不可达的 AOF 追加分支。
- 修复两处由 race detector 定位的并发缺陷：订阅连接关闭与写循环竞争同一个
  写缓冲；订阅循环清理连接上下文与 redcon 回调竞争 context 字段。

### Changed
- **行为变更**：`SET` 遇到无法识别的选项现在返回 `ERR syntax error`，
  而不是静默忽略。依赖旧有「多余参数被忽略」行为的调用方需要调整。
- **行为变更**：`SET` 不带过期选项时会清除该 key 原有的 TTL（Redis 语义）。
  此前 TTL 从未被写入，所以实际影响仅限于新写入的带 TTL 数据。
- **行为变更**：`SCAN` 不再一次返回全部 key，调用方必须循环到游标为 `0`。
  使用客户端库 `scan_iter` / `Iterator` 的代码无需改动。
- **行为变更**：类型不匹配的操作从静默返回空值改为返回 `WRONGTYPE` 错误。
  此前依赖「读 list 得到 nil」的代码会开始收到错误。
- 每个逻辑数据库新增一份 key 迭代索引供 SCAN 游标使用，每个 key 约增加
  24 字节元数据开销。

### Known Limitations
- `SCAN` 迭代过程中若发生删除，索引采用尾元素填洞，被移动的 key 可能在本轮
  迭代中被跳过。静态 keyspace 上保证不重不漏。
- 过期本身不写入 AOF 删除记录，「写入 → 过期 → 重启」的 key 仍可能被重放成
  一个已过期的 key，由读取时的惰性过期兜底。
- `MULTI` / `EVAL` / 阻塞命令 / RESP3 仍未实现。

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
