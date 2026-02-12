# QLite Redis 日志说明

## 1. 概述

采用 Go 标准库 `log/slog` 进行结构化日志输出，默认 JSON 格式，便于 ELK、Loki、Datadog 等日志系统收集与检索。

## 2. 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| LOG_LEVEL | info | 日志级别：debug, info, warn, error |
| LOG_FORMAT | json | 输出格式：json（生产推荐）, text（开发可读） |

## 3. 输出格式

### 3.1 JSON（生产推荐）

```json
{"time":"2026-02-13T01:57:34.090844+08:00","level":"INFO","msg":"Redis server listening","addr":":16379"}
{"time":"2026-02-13T01:57:34.41539+08:00","level":"INFO","msg":"api_request","method":"GET","path":"/api/v1/health","status":200,"duration_ms":0,"client_ip":"127.0.0.1"}
```

每条日志一行，便于按行解析与流式采集。

### 3.2 字段说明

| 字段 | 说明 |
|------|------|
| time | RFC 3339 时间戳 |
| level | DEBUG, INFO, WARN, ERROR |
| msg | 日志消息 |
| 其他 | 结构化键值对（如 addr, method, path, status） |

## 4. 日志类型

### 4.1 启动与关闭

| msg | 说明 |
|-----|------|
| Redis server listening | Redis 协议端口已监听 |
| Control API server listening | REST API 端口已监听 |
| RDB loaded | 持久化数据加载成功 |
| shutting down | 收到关闭信号 |
| shutdown complete | 优雅关闭完成 |
| shutdown timeout | 关闭超时 |

### 4.2 API 请求（api_request）

每条 API 请求会记录：

| 字段 | 说明 |
|------|------|
| method | HTTP 方法 |
| path | 请求路径 |
| status | 响应状态码 |
| duration_ms | 耗时（毫秒） |
| client_ip | 客户端 IP |

### 4.3 租户操作

| msg | 说明 |
|-----|------|
| tenant created | 租户创建成功，含 instance_id |
| tenant deleted | 租户删除成功，含 instance_id |

### 4.4 持久化

| msg | 说明 |
|-----|------|
| RDB dumped successfully | 快照保存成功 |
| error dumping RDB | 快照保存失败 |

### 4.5 安全事件

| msg | 说明 |
|-----|------|
| connection rejected: too many per IP | 单 IP 连接数超限 |
| AUTH rejected: IP locked | AUTH 失败过多导致 IP 锁定 |

### 4.6 错误与警告

| msg | 说明 |
|-----|------|
| failed to load RDB | 启动时加载持久化失败 |
| error stopping Redis server | 停止 Redis 时出错 |
| error stopping API server | 停止 API 时出错 |

## 5. 收集建议

- ** stdout**：日志输出到标准输出，由 systemd、Docker、K8s 等捕获
- **JSON**：生产环境设置 `LOG_FORMAT=json`
- **Level**：生产环境通常 `LOG_LEVEL=info`，排查问题时临时改为 `debug`
- **采集**：结合 Fluentd、Vector、Promtail 等接入日志平台
