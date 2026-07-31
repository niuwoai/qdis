# QLite Redis Kubernetes 部署

当前清单部署单个 QLite Redis 主节点，镜像固定为：

```text
harbor.vibapp.net:30083/tokenhub/qdis:1.16.0-rc3
```

不要直接把 `StatefulSet.spec.replicas` 调大。每个 QLite Redis 进程拥有独立的
内存 keyspace 和持久化文件；高可用需要单独部署从节点并设置 `REPLICA_OF`。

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

Harbor 为私有仓库时，还需创建拉取凭据：

```bash
kubectl -n qdis create secret docker-registry harbor-vibapp \
  --docker-server=harbor.vibapp.net:30083 \
  --docker-username='<harbor-username>' \
  --docker-password='<harbor-password>'
```

`secret.example.yaml` 只用于展示结构，不能直接用于生产。

## 3. 部署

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

## 容量与发布注意事项

- 默认 Pod 内存上限为 8GiB，Go 软内存上限为 6GiB。所有租户配额之和建议
  不超过 3GiB；修改 Pod 限制时应同步修改 `GO_MEMORY_LIMIT_BYTES`。
- PVC 默认 20GiB。原子 RDB 保存可能同时存在主文件、`.bak` 和 `.tmp`，
  还需给 AOF 与 rewrite 留空间。
- Pod 收到 SIGTERM 后会保存 RDB；`terminationGracePeriodSeconds` 当前为
  120 秒，大数据集应按实测 dump 时间继续放宽。
- Redis 与控制面 Service 默认都是 ClusterIP。需要公网暴露 Redis 时，另建
  LoadBalancer/Ingress TCP 配置，并配套 NetworkPolicy 或云安全组。
- 清单固定为 linux/amd64 镜像，因此使用
  `nodeSelector: kubernetes.io/arch: amd64`。
