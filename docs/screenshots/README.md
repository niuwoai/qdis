# QDis 管理工作台截图

以下是 1.18.0-rc1 本机启动主从集群（`primary` + `replica-a`，开启 AOF、OIDC 登录与只读 MCP 授权）后在 Chrome 中的实机验收原图。中英文工作台展示同一次集群采样与活动授权，便于对照。截图中的集群名、节点别名和回环连接端点仅用于本地验收，不含任何真实凭据或业务键值。

| 界面 | 简体中文 | English |
| --- | --- | --- |
| AI 诊断工作台（主节点 + 活动授权） | [桌面版 · 1440 × 1049](diagnostics-zh-CN.png) | [Desktop · 1440 × 1071](diagnostics-en.png) |
| AI 诊断工作台（副本复制明细） | [桌面版 · 1440 × 1049](diagnostics-replica-zh-CN.png) | — |
| AI 诊断工作台（窄屏 / 移动端） | [375 × 1935](diagnostics-mobile-zh-CN.png) | — |
| 组织账号登录 | [1440 × 900](login-zh-CN.png) | — |
| MCP 只读授权确认 | [1440 × 1049](consent-zh-CN.png) | — |

## 从仓库根目录的 README 引用

```markdown
![QDis 管理工作台：主从集群诊断预览与 MCP 活动授权](docs/screenshots/diagnostics-zh-CN.png)

![QDis admin console: cluster diagnostics and active MCP grants](docs/screenshots/diagnostics-en.png)

![QDis 管理工作台：组织 OIDC 登录](docs/screenshots/login-zh-CN.png)

![QDis 管理工作台：MCP 只读授权确认](docs/screenshots/consent-zh-CN.png)

![QDis 管理工作台：副本节点复制状态与资源明细](docs/screenshots/diagnostics-replica-zh-CN.png)

![QDis 管理工作台：移动端窄屏布局](docs/screenshots/diagnostics-mobile-zh-CN.png)
```

更新截图时，按[管理台验收说明](../mcp-diagnostics.md)运行浏览器测试。测试会在 `reports/` 下创建独立目录；核对语言、界面状态和脱敏情况后，再按上表的固定文件名更新原图。
