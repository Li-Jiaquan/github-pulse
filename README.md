# GitHub Pulse · 实时 GitHub 热榜大数据监控大屏

[![License: MIT](https://img.shields.io/badge/License-MIT-black.svg)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-blue.svg)
![Apache Flink 2.3.1](https://img.shields.io/badge/Flink-2.3.1-E6526F.svg)
![Apache Spark 4.3.0](https://img.shields.io/badge/Spark-4.3.0-E25A1C.svg)
![Kafka 4.x KRaft](https://img.shields.io/badge/Kafka-4.x%20KRaft-231F20.svg)

基于 **GitHub REST API → Kafka → Apache Flink → HDFS / MySQL → Apache Spark → FastAPI 大屏** 的端到端实时 + 离线大数据实战项目。支持**实时日榜（每 5 分钟刷新、每日 00:00 自动重置）**、**周/月/年周期排行榜**、**过滤 Bot 机器人双口径切换**、**黑马新星榜（`stars_per_day`）**、**编程语言分布**、**热门 Topic 标签**与 **Flink 链路健康监控**。

![GitHub Pulse 大屏效果预览](docs/assets/dashboard-preview.png)

---

## 1. 系统架构

```text
GitHub REST API (/events & /search/repositories)
        │
        ▼
[collector] (Python + uv, ETag 增量轮询 + 内存去重)
        │
        ▼
Apache Kafka 4.x KRaft (github-events / github-hot-repos)
        │
        ▼
[flink-job] (Flink 2.3.1 流式清洗 + 状态去重 + 脏数据隔离)
   ├── 分支 A：HDFS / 共享存储 DWD 明细 (dt=YYYY-MM-DD/hr=HH)
   │                │
   │                ▼
   │          [spark-job] (Spark 4.3.0 批量计算周/月/年榜、语言占比、趋势)
   │                │
   └── 分支 B：实时日榜 (00:00 重置，每 5 分钟刷新) ──► MySQL 8.4 (13 张 ADS 表)
                                                             │
                                                             ▼
                                                  [dashboard] (FastAPI + 原生前端)
```

---

## 2. 三种极速部署方式（按需选择）

### 方式一：30 秒零依赖预览大屏（`DEMO_MODE`）

只想先看大屏界面与交互效果，无需启动 Kafka / Flink / MySQL：

```bash
cd dashboard
cp .env.example .env
# 将 .env 中的 DEMO_MODE=false 改为 DEMO_MODE=true
uv sync
uv run github-dashboard
```

浏览器打开：`http://127.0.0.1:8000`

---

### 方式二：3 分钟 Docker Compose 一键全链路部署（推荐）

只需安装 Docker 与 Docker Compose，一条命令自动拉起 **MySQL 8.4 + Kafka KRaft + Python 采集器 + Flink 2.3.1 + Spark 4.3.0 + 大屏 Web**：

```bash
cp .env.example .env
# 强烈建议在 .env 中填入你的 GITHUB_TOKEN（公开只读即可，限流从 60 次/h 提升至 5000 次/h）
docker compose up -d --build
```

启动后访问：
- **实时可视化大屏**：`http://localhost:8000`
- **Flink Web 控制台**：`http://localhost:8081`

查看采集与作业日志：
```bash
docker compose logs -f collector flink-submitter spark-batch dashboard
```

---

### 方式三：多节点分布式集群部署（VMware / 物理机）

适合毕业设计、集群实验与生产环境（1 台 NameNode/Flink/Spark/MySQL + 3 台 DataNode/Kafka KRaft 节点），完整部署步骤请参考：[docs/cluster-deploy.md](docs/cluster-deploy.md)。

---

## 3. 目录结构

| 目录 | 说明 | 核心技术栈 |
| --- | --- | --- |
| `collector/` | GitHub API 增量采集脚本，支持 ETag 缓存、限流保护、Dry-Run | Python 3.12, `uv`, `confluent-kafka`, `httpx` |
| `flink-job/` | 实时流式清洗、24h 状态去重、脏数据隔离、每 5 分钟日榜与 0 点重置 | Java 17, Flink 2.3.1, Kafka Connector, FileSink |
| `spark-job/` | 基于 DWD → DWS 日汇总层的周/月/年榜计算，以及 HDFS 小文件无损合并与分层 TTL 生命周期治理 | Java 17, Spark 4.3.0 SQL, Parquet, MySQL JDBC |
| `dashboard/` | 实时监控大屏后端 API 与前端展示（支持 `DEMO_MODE`） | FastAPI, Uvicorn, PyMySQL, Tailwind CSS |
| `deploy/` | Docker Compose 所需的 Dockerfile、MySQL 建表初始化与提交脚本 | Docker, MySQL 8.4, Kafka 4.0 |
| `docs/` | 集群分布式部署文档与效果预览截图 | Markdown |

---

## 4. 数据仓库模型（MySQL 13 张核心表）

- **实时层（Flink 每 5 分钟更新，每日 00:00 重置）**：
  - `ads_github_daily_ranking`（支持 `bot_filtered` 含/不含 Bot 双口径）
  - `ads_github_daily_overview`（事件总量、人类/Bot 占比、Star/Fork、5 类事件分布）
  - `ads_github_daily_trend_5m`（当日每 5 分钟时间序列）
  - `ads_github_daily_language_stats`（实时编程语言分布）
  - `ads_github_rising_repos`（黑马新星榜，`stars_per_day`）
  - `ads_github_daily_topic_stats`（热门开源 Topic Top 20）
  - `ads_flink_pipeline_metrics`（当前分区、去重通过率、脏数据计数）
- **周期层（Spark 计算周/月/年榜）**：
  - `ads_github_period_ranking`、`ads_github_period_language_stats`、`ads_github_period_overview`、`ads_github_period_rising_repos`、`ads_github_period_topic_stats`、`ads_github_period_daily_trend`

---

## 5. 开源协议

本项目基于 [MIT License](LICENSE) 开源。
