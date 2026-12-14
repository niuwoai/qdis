# QDis 管理员工作台与 MCP 集群诊断

1.18.0-rc1 · 2026-12-13 · 基于 `076a0f0` 的独立功能。未包含另行开发的 1.17.0-rc3 修复。

管理员用组织 OIDC 账号登录，先查看集群成员和即将共享的摘要，再给指定 AI 客户端开通只读访问。客户端通过 HTTPS 的 MCP Streamable HTTP 接口取证并作出解释。QDis 不调用外部模型，不需要模型厂商密钥。外部客户端可能将摘要发送给组织以外的服务，授权前应核对数据范围和组织政策。

## 管理员操作

1. 打开管理站点的 `/admin/`，选择“通过组织账号登录”。登录后只列出本账号有权限管理的集群。工作台默认简体中文，可切换英语，布局见[设计规范](design-system.md)。
2. 选择集群并核对共享预览。节点列表保留失联成员，选择节点可查看本轮采样明细。页面前台每 10 秒请求一次预览，也可手动刷新。预览与工具使用同一采集器，调用时间不同时可能对应不同轮次。
3. 打开“MCP 访问”并确认。复制“连接端点”中的 HTTPS 地址。地址不含凭据，开启开关后仍需逐个同意客户端的请求。
4. 在已经登记的客户端中选择 Streamable HTTP 和 OAuth，使用该端点和预登记的客户端 ID 发起连接。浏览器会显示客户端、集群、只读范围和最长有效期。核对后选择“允许只读访问”或“拒绝”。
5. 在“活动授权”查看客户端、授权人摘要、最近工具调用和到期时间。撤销单条授权会取消在途采集。关闭集群访问会同时撤销该集群所有管理员签发的授权和未兑换授权码。退出登录会收回本次会话的授权。已交付给客户端的数据无法收回。

## 构建

默认 Go 构建保留原控制 API 和可选的节点采样，不依赖 Node。要使用 Web 和 MCP，需要 Go 1.25.1 或以上、Node.js 22.18 或以上、Yarn Classic 1.22.22。在仓库根目录依次执行以下命令。

```bash
yarn --cwd web install --frozen-lockfile --ignore-scripts
```

```bash
yarn --cwd web typecheck && yarn --cwd web lint && yarn --cwd web test
```

```bash
yarn --cwd web build
```

```bash
go build -mod=vendor -tags qdis_web -o dist/qlite-redis-web ./cmd/qlite-redis
```

`web/dist/index.html`、`app.js` 和 `app.css` 由 Vite 生成。Go 只嵌入这三个文件。前端不读取部署凭据，禁止用 `VITE_` 变量传入密钥。缺少资源时带标签构建会失败。未带标签的二进制收到 `QDIS_DIAGNOSTICS` 时拒绝启动，避免开放无法完成浏览器确认的授权服务。

容器打包脚本会再次在宿主机交叉编译。构建前先完成前端步骤，使用下列命令将标签传给 Go，仅构建本地镜像。

```bash
GOFLAGS=-tags=qdis_web PUSH=0 PUSH_LATEST=0 IMAGE_REPO=qdis ./deploy/publish-image.sh
```

依赖已固定在 [Go 模块清单](../go.mod) 及 [Yarn 锁文件](../web/yarn.lock)。更新 Go 依赖时注意 `go mod vendor` 会覆盖 [redcon 本地优化](../vendor/github.com/tidwall/redcon/QLITE_PATCH.md)，需保留并验证该补丁。

## 配置管理站点

默认所有新增路由关闭。提供 `QDIS_DIAGNOSTICS` 才启用 Web 和 MCP。值为单个 JSON 对象，可由部署系统注入。以下示例只使用保留域名和别名，不含任何密钥。单机部署可删去第二个节点。

```json
{
  "origin": "https://console.example.invalid",
  "oidc": {
    "issuer": "https://login.example.invalid",
    "client_id": "qdis-admin",
    "group_claim": "groups",
    "scopes": ["groups"]
  },
  "clients": [
    {
      "id": "desktop",
      "name": "Ops desktop",
      "redirect_uri": "http://127.0.0.1:9411/callback"
    }
  ],
  "clusters": [
    {
      "id": "cache-east",
      "groups": ["cache-operators"],
      "nodes": [
        {"alias": "primary", "role": "master"},
        {
          "alias": "replica-a",
          "role": "replica",
          "upstream": "primary",
          "url": "https://member-a.example.invalid",
          "key_env": "QDIS_NODE_KEY_REPLICA_A"
        }
      ]
    }
  ]
}
```

| 运行时变量 | 配置位置及用途 |
|---|---|
| `QDIS_DIAGNOSTICS` | 管理站点。`origin` 为浏览器看到的 HTTPS 源站，不含路径、查询串或结尾斜线 |
| `QDIS_OIDC_CLIENT_SECRET` | 仅在管理站点由密钥管理系统注入，供后端向身份源换码使用 |
| `QDIS_SAMPLE_KEY` | 只在需要被其他管理站点采集的节点上配置。单独设置即可开放内部只读采样，不会启动 Web 或 OIDC |
| `QDIS_NODE_KEY_*` | 管理站点按 `key_env` 引用远端相应节点的 `QDIS_SAMPLE_KEY`。前缀后的名称为 1 至 64 个大写字母、数字或下划线 |
| `QDIS_SAMPLE_UPSTREAM` | 在副本上设置预期上游的公开别名，例如 `primary`。仅用于诊断比对，不改变复制来源。缺失时无法确认上游关系 |

每个远端节点都要使用独立密钥，即使分属不同集群，管理站点也会拒绝重复的密钥值。推荐使用 32 个随机字节的 base64url 或十六进制编码。运行时值须为 32 至 512 字节且符合 Bearer 语法。不要复用 `CONTROL_TOKEN`、`MASTER_TOKEN`、OIDC 密钥或管理站点自身的入站采样密钥。禁止把凭据写入清单、前端、仓库或访问日志。轮换时同步更新对应两端，重启对应进程并校验覆盖情况。

- **组织身份源**需提供 HTTPS Discovery、JWKS 和授权码流程，支持 S256 PKCE。预先登记 `origin` 加 `/admin/callback` 的完整 HTTPS 地址。后端优先用 `client_secret_basic`，也支持明确声明的 `client_secret_post`。`openid` 自动加入，其余 scope 按实际身份源配置，无需额外 scope 时可省略 `scopes`。
- **集群权限**来自签名 ID Token 顶层字符串数组，默认字段为 `groups`。逐项区分大小写匹配，任一允许组匹配即可。缺失、格式异常、嵌套对象和无匹配均不授予集群权限。主体由 `iss` 和 `sub` 确定，不依赖邮箱或姓名。
- **MCP 客户端**是独立登记的公共 OAuth 客户端。一个 ID 对应一个固定回调，必须为 HTTPS 或回环 IP 的 HTTP 地址，不带用户信息、查询或片段。回调必须精确匹配，包括端口。首版没有动态注册、随机端口匹配和刷新令牌。仅支持动态注册的客户端需要先具备静态客户端配置能力。
- **成员清单**最多 64 个集群，每个最多 32 个节点。集群及节点使用非敏感别名，以 ASCII 字母或数字开头，其余允许字母、数字、点、下划线与连字符，最长 64 字符，不使用 IP。空清单显示无节点。非空清单为一个 `master` 和零到多个直接指向它的 `replica`。一个无 `url` 且无 `key_env` 的成员代表本机，整个配置最多出现一次。远端只接受无路径的 HTTPS 源站，不能在多个集群重复登记同一源站。禁止使用业务标识或真实地址作为展示别名。

## 网络和权限边界

管理面与原控制 API 共用 HTTP 监听。保持默认 `127.0.0.1:16380`，在同机或同 Pod 内用反向代理终止 TLS。新增路由拒绝非回环对端的明文请求，不信任转发头作为授权依据。后端访问身份源和成员时使用系统信任的证书链，不跟随重定向。

- 浏览器入口只放行 `/admin/` 及其子路径、`/oauth/authorize`、`/oauth/token`、`/.well-known/oauth-protected-resource/mcp`、`/.well-known/oauth-authorization-server` 和 `/mcp`。保留原始 Host 和 Origin，禁止透传 `/api/v1/`。禁止记录查询串、请求体、响应体、Cookie 和认证头。关闭代理缓存、事件流缓冲及自动重试，流式读取超时应大于 30 秒。
- 成员在独立内网 HTTPS 入口仅开放 `GET /internal/diagnostics/sample`，限制来源为聚合器。该路径不应在浏览器入口开放。旧控制凭据、节点采样、浏览器会话和 MCP Bearer 不可互换。
- OIDC 采用一次性 state、nonce 和授权码，登录窗口 5 分钟，验证签名、发行方、受众、必要的 `azp` 和时间。浏览器使用 HttpOnly、Secure、SameSite=Lax 的 Cookie。管理写请求要求同源 JSON 和 `X-CSRF-Token`，详见 [API](API.md)。
- 会话最长 15 分钟且不超过身份断言期限。重新登录时复核权限，撤销已失去集群的授权。首版未接入外部身份源停用通知，账号停用后旧会话可能继续有效至到期。紧急停用时由其他管理员关闭相关集群的 MCP 访问，并按需限制入口。
- 资源固定为 `origin` 加 `/mcp`。客户端登录请求和换码均需精确绑定 `resource`、客户端 ID 及回调，使用 S256 PKCE。仅支持 `diagnostics:read`。浏览器确认窗口 5 分钟，一次性授权码最长 1 分钟，访问凭据最长 10 分钟且不能晚于会话到期。每次请求独立授权。会话、授权和开关只存在单进程内存中，重启后全部失效并关闭。不要将此入口轮询分发到多个独立实例。
- `POST /mcp` 使用官方 Go SDK 的无状态 Streamable HTTP 传输，客户端在 Accept 中同时声明 `application/json` 和 `text/event-stream`。未授权返回 401 和资源发现提示，已授权的独立 GET 事件流返回 405。每份授权每分钟最多 60 个传输请求，单请求最长写期限 30 秒。原控制 API 写期限保持 10 秒。MCP 与预览合计最多 16 个并发请求，其他管理操作使用独立的 16 个名额。请求体上限 32 KiB，单个诊断投影上限 256 KiB。

## 只读工具和数据口径

四个工具均使用空参数对象 `{}`，集群已由授权确定。不能传入目标地址、路径、节点、其他集群或 Redis 命令。无配置修改、主从切换、重启、导出或键值读取能力。输出只含白名单字段，审计只记录主体摘要、客户端和集群标识、工具、结果分类及耗时等必要信息。

| 工具 | 可见证据和解释限制 |
|---|---|
| `cluster_overview` | 预期成员、可达数、角色、版本、采样时间、就绪证据与异常。本机单节点标记 `local_only`。旧健康接口不能证实就绪，缺乏证据时为 `null` |
| `replication_status` | 声明的上游别名、连接状态、全量同步次数、世代和字节位点。上游关系匹配、链路有效、同代、采样相差不超过 2 秒且主节点位点不小于副本时才返回 `lag_bytes`。字节差不能换算成延迟秒数 |
| `persistence_status` | AOF 开关、刷盘策略、重写状态、含待写缓冲的字节数和快照文件大小。仅暴露已观察到的写入或同步故障，未观察到时完整写入健康仍未知。采样不会主动刷盘。快照存在不能证明可恢复 |
| `resource_pressure` | Go 堆、峰值 RSS、快照盘和 AOF 盘可用及总量、一分钟负载、租户总用量、当秒请求和淘汰计数。两个目录可能在同一卷，容量不能相加。不限流租户缺少窗口计数时聚合 QPS 为未知 |

采集全局并发上限 4，单节点限时 2 秒，整轮限时 5 秒，远端响应上限 8 KiB。相同清单合并并发请求并缓存最多 2 秒。节点状态为 `ok`、`unavailable`、`timeout`、`invalid` 或 `stale`。采样满 15 秒过期。`reachable` 包含返回合法过期样本的节点，不能当作健康数。缺测显示未知，失联节点仍保留在分母中。此处集群指 [QDis 一主多从](DISASTER-RECOVERY.md)，没有分片发现或自动故障切换。

## 隔离验收和回滚

以下是验收命令。生产身份源、真实集群和反代需在部署环境单独验证。测试身份源仅在本地回环 HTTPS 监听，使用临时签名密钥和临时数据。

可先在纯 Go 环境验证签名登录、权限隔离、四个工具和授权撤销。`TestAdminPlaneSignedLogin` 还检查同一 POST 在撤销前收到禁止缓存的 SSE 事件、撤销后收到 401。`web` 包用内存文件系统检查静态路由白名单。实际的 Vite 产物需要再用带标签的构建与浏览器核验。

```bash
go test -mod=vendor -count=1 ./internal/adminplane ./internal/console ./web
```

```bash
go vet -mod=vendor ./...
```

```bash
go test -mod=vendor -tags qdis_web -race -count=1 -timeout=6m ./...
```

```bash
yarn --cwd test/browser install --frozen-lockfile --ignore-scripts
```

```bash
QDIS_BROWSER_TEST=1 go test -mod=vendor -tags qdis_web -count=1 -run '^TestConsoleBrowser$' -v ./internal/adminplane
```

浏览器测试使用本机 Chrome，可用 `QDIS_CHROME` 指定可执行文件。核对桌面和窄屏、中英切换、授权确认、四工具事件流、撤销后 401。进程级测试使用独立回环端口和随机凭据，生成 `reports/` 下的 JSON 和 Markdown 报告。

```bash
ruby -EUTF-8 test/diagnostics_test.rb ./dist/qlite-redis-web
```

部署前保存旧二进制和运行配置，核对版本与 `X-QLite-Version`，先在隔离环境模拟部分节点不可达、同代和换代、授权到期、跨集群拒绝与流式撤销。部署后核对代理不缓存、不记录凭据，验证普通控制 API 和数据读写仍正常。

紧急停止共享时先关闭相应集群访问，必要时撤下代理路由。完全禁用时移除 `QDIS_DIAGNOSTICS`、`QDIS_SAMPLE_KEY` 及相关身份源和采样环境变量，按已有运维流程重启或恢复上一版二进制与配置。确认新增路由返回 404、旧授权无法恢复、旧控制接口与 Redis 数据路径正常。此功能没有数据库迁移或持久化格式变更。
