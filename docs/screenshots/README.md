# QDis 管理工作台截图

以下是 1.18.0-rc1 在 Chrome 中的验收原图。中英文工作台展示同一次采样，便于对照。截图中的集群名和连接端点仅用于本地测试。

| 界面 | 简体中文 | English |
| --- | --- | --- |
| AI 诊断工作台 | [桌面版 · 1440 × 1004](diagnostics-zh-CN.png) | [Desktop · 1440 × 1026](diagnostics-en.png) |
| AI 诊断工作台（窄屏） | [375 × 1815](diagnostics-mobile-zh-CN.png) | — |
| 组织账号登录 | [1440 × 900](login-zh-CN.png) | — |
| MCP 只读授权确认 | [1440 × 1004](consent-zh-CN.png) | — |

## 从仓库根目录的 README 引用

```markdown
![QDis 管理工作台：预览集群诊断信息并管理 MCP 只读访问](docs/screenshots/diagnostics-zh-CN.png)

![QDis admin console: cluster diagnostics and read-only MCP access](docs/screenshots/diagnostics-en.png)
```

更新截图时，按[管理台验收说明](../mcp-diagnostics.md)运行浏览器测试。测试会在 `reports/` 下创建独立目录；核对语言、界面状态和脱敏情况后，再按上表的固定文件名更新原图。
