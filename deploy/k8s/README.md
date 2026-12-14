# QLite Redis Kubernetes 部署

当前清单部署单个 QLite Redis 主节点，默认使用本地镜像：

```text
qdis:1.18.0-rc1
```

不要直接把 `StatefulSet.spec.replicas` 调大。每个 QLite Redis 进程拥有独立的
内存 keyspace 和持久化文件；高可用需要单独部署从节点并设置 `REPLICA_OF`。

默认清单没有启用 Web、MCP 或节点采样。需要管理台时，先按[诊断接入说明](../../docs/mcp-diagnostics.md)构建 `qdis_web` 版本，在同一 Pod 内用反向代理终止 TLS 并通过回环地址访问 Go 监听。仅从集群 Secret 注入凭据，独立限制节点采样的访问来源。不要将整个控制端口配置为公开 Ingress，也不要通过负载均衡轮询多个独立的授权进程。

## 1. 创建 namespace

```bash
kubectl apply -f deploy/k8s/namespace.yaml
```

## 2. 创建 Secret

生成强随机 `CONTROL_TOKEN`，不要把真实值写入 Git：

```bash
kubectl -n qdis create secret generic qlite-redis-secret \
  --from-literal=CONTROL_TOKEN='<replace-with-a-strong-random-token>'
```

`secret.example.yaml` 只用于展示结构，不能直接用于生产。

## 3. 部署

部署前可将 `deploy/k8s/qlite.yaml` 中的 `qdis:1.18.0-rc1` 替换为你已发布的
镜像地址。私有镜像仓库的拉取凭据请按所在 Kubernetes 平台的文档配置。

```bash
kubectl apply -f deploy/k8s/qlite.yaml
kubectl -n qdis rollout status statefulset/qlite-redis
kubectl -n qdis get pod,svc,pvc
```

集群内连接地址：

- Redis 协议：`qlite-redis.qdis.svc.cluster.local:16379`
- 控制 API：`http://qlite-control.qdis.svc.cluster.local:16380`

## 4. 检查

```bash
kubectl -n qdis port-forward service/qlite-control 16380:16380
curl http://127.0.0.1:16380/api/v1/health
```

启动和存活检查使用 `GET /api/v1/live`。只有 `GET /api/v1/health` 返回 200 才接流量。副本尚未同步、失联或存储异常会使就绪检查返回 503，避免因上游故障反复重启 Pod。大库恢复超过 300 秒时应按演练耗时调整启动探针预算。

## 容量与发布注意事项

- 此清单默认启用 AOF。旧版已重写的 PVC 须先按[灾备与升级说明](../../docs/DISASTER-RECOVERY.md)停写、备份、离线核验并转换到新卷。保留旧卷和旧镜像用于回滚，禁止让两版同时写同一卷。

- 默认 Pod 内存上限为 8GiB，Go 软内存上限为 6GiB。所有租户配额之和建议
  不超过 3GiB；修改 Pod 限制时应同步修改 `GO_MEMORY_LIMIT_BYTES`。
- PVC 默认 20GiB。原子 RDB 保存可能同时存在主文件、`.bak` 和 `.tmp`，
  还需给 AOF 与 rewrite 留空间。
- Pod 收到 SIGTERM 后，无 AOF 模式会保存 RDB；AOF 模式只 flush/sync 增量，
  不在停机路径触发全量 rewrite。`terminationGracePeriodSeconds` 当前为 120 秒。
- Redis 与控制面 Service 默认都是 ClusterIP。需要公网暴露 Redis 时，另建
  LoadBalancer/Ingress TCP 配置，并配套 NetworkPolicy 或云安全组。
- 清单固定为 linux/amd64 镜像，因此使用
  `nodeSelector: kubernetes.io/arch: amd64`。
