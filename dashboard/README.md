# GitHub Pulse 实时热榜监控大屏 (`dashboard`)

连接集群 **MySQL 8.4**（`<CLUSTER_IP>:3306/github_hotlist`）与 **Flink 2.3.1 REST API**（`http://<CLUSTER_IP>:8081`）的本地可视化大屏服务，支持**实时日榜 / 周榜 / 月榜 / 年榜**切换、**过滤 Bot 机器人**双口径切换、24 小时 5 分钟实时走势、5 类事件占比、热门语言分布、黑马新星榜、热门 Topic 标签与 Flink 链路健康监控。

## 启动方式

```powershell
cd dashboard
uv sync
uv run github-dashboard
```

启动后浏览器访问：`http://127.0.0.1:8000`

## 接口说明

- `GET /`：大屏前端页面
- `GET /api/health`：MySQL 与 Flink 集群健康状态检查
- `GET /api/dashboard?period={daily|weekly|monthly|yearly}&bot_filtered={1|0}`：大屏聚合数据接口
