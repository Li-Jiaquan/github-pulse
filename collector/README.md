# GitHub 热榜实时数据采集器 (`github-collector`)

面向实时 GitHub 热榜可视化大屏大数据链路的第一步：**GitHub REST API → Python 采集脚本 → Kafka 消息队列**。

本采集器使用 `uv` 管理 Python 依赖与虚拟环境，通过双通道采集模式同时覆盖「实时事件流」与「周期性热门仓库榜单快照」，并针对下游 Flink / Spark Structured Streaming / ClickHouse 消费做了字段扁平化、事件时间毫秒时间戳与分区键设计。

---

## 1. 整体数据流架构

```text
GitHub REST API
  ├── GET /events (ETag + X-Poll-Interval + event_id 去重)
  │        │
  │        ▼
  │   Kafka Topic: github-events       (Key = repo_name)
  │
  └── GET /search/repositories (daily_rising / weekly_rising / active_hot)
           │
           ▼
      Kafka Topic: github-hot-repos    (Key = repo_name)
           │
           ▼
   Flink / Spark / ClickHouse ──► 实时 GitHub 热榜可视化大屏
```

### 为什么采用双通道采集？

1. **实时事件流 (`github-events`)**：采集全站公开事件（Star/Watch、Fork、Release、PR、Issue、Push 等），每条事件附带 `event_ts_ms` 与预设 `heat_weight`（热度权重），适合 Flink 滑动窗口（如最近 5 分钟、1 小时）实时计算仓库热度榜与语言活跃度。
2. **热门仓库快照 (`github-hot-repos`)**：定期拉取「日榜新星 (`daily_rising`)」「周榜新星 (`weekly_rising`)」「高星活跃仓库 (`active_hot`)」的精确 Star/Fork/Issue/语言/Topic 指标，适合补齐仓库维表与官方榜单趋势曲线。

---

## 2. 快速开始

### 环境要求
- 已安装 [uv](https://docs.astral.sh/uv/)（推荐 0.5+）
- （可选）运行中的 Kafka 集群；若暂未启动 Kafka，可先用 `--dry-run` 模式在本地验证采集结果

### 安装依赖

```powershell
cd collector
uv sync
```

### 配置环境变量

复制 `.env.example` 为 `.env` 并按需修改：

```powershell
Copy-Item .env.example .env
```

> **强烈建议配置 `GITHUB_TOKEN`**（GitHub Settings → Developer settings → Personal access tokens → Fine-grained 或 Classic token，公开仓库无需勾选任何敏感权限）。
> - 未配置 Token：仅 **60 次/小时**（极易触发限流）
> - 配置 Token：提升至 **5000 次/小时**

### 本地无 Kafka 试跑（Dry-Run）

单次采集并将结果保存为本地 JSONL 文件查看：

```powershell
uv run github-collector --dry-run --once --mode all --dump-file .\sample_output.jsonl
```

### 正式运行（写入 Kafka）

确保 Kafka 已启动并配置好 `.env` 中的 `KAFKA_BOOTSTRAP_SERVERS`，然后启动持续采集：

```powershell
# 同时采集事件流与热门仓库快照（默认）
uv run github-collector

# 仅采集实时事件流
uv run github-collector --mode events

# 仅采集热门仓库快照
uv run github-collector --mode repos

# 单次运行测试
uv run github-collector --once
```

---

## 3. Kafka Topic 与数据结构设计

所有消息均采用 **UTF-8 JSON** 编码，Kafka Message Key 统一使用 `repo_name`（如 `torvalds/linux`），确保同一仓库的事件落入同一分区以保证局部有序。

### Topic 1: `github-events`（实时事件流）

| 字段名 | 类型 | 说明 | 示例 |
| --- | --- | --- | --- |
| `event_id` | string | GitHub 全局唯一事件 ID | `"45123456789"` |
| `event_type` | string | 事件类型 | `"WatchEvent"`, `"ForkEvent"` |
| `action` | string \| null | 子动作（如 `started`, `opened`） | `"started"` |
| `repo_id` | int | 仓库数字 ID | `2325298` |
| `repo_name` | string | 仓库全名（`owner/repo`，兼作 Kafka Key） | `"torvalds/linux"` |
| `repo_url` | string | 仓库 GitHub 页面地址 | `"https://github.com/torvalds/linux"` |
| `actor_id` | int | 触发用户 ID | `123456` |
| `actor_login` | string | 触发用户名 | `"alice"` |
| `org_login` | string \| null | 所属组织名 | `"apache"` |
| `is_public` | bool | 是否公开仓库 | `true` |
| `event_time` | string | 事件发生 UTC ISO8601 时间 | `"2026-12-07T12:00:00Z"` |
| `event_ts_ms` | int | 事件发生 UTC 毫秒时间戳（Flink Watermark 推荐字段） | `1796644800000` |
| `collected_at` | string | 采集器抓取 UTC ISO8601 时间 | `"2026-12-07T12:00:05Z"` |
| `collected_ts_ms` | int | 采集器抓取 UTC 毫秒时间戳 | `1796644805000` |
| `commit_count` | int \| null | `PushEvent` 提交数 | `3` |
| `ref` | string \| null | 分支或标签引用 | `"refs/heads/main"` |
| `pr_number` | int \| null | `PullRequestEvent` PR 编号 | `42` |
| `pr_merged` | bool \| null | PR 是否已合并 | `true` |
| `issue_number` | int \| null | `IssuesEvent` / `IssueCommentEvent` 编号 | `108` |
| `forkee_full_name` | string \| null | `ForkEvent` 新仓库全名 | `"bob/linux"` |
| `release_tag` | string \| null | `ReleaseEvent` 发布版本号 | `"v1.2.0"` |
| `heat_weight` | float | 预设热度权重（Fork=4.0, Release=3.5, Watch=3.0, PR=2.5 等） | `3.0` |

### Topic 2: `github-hot-repos`（热门仓库快照）

| 字段名 | 类型 | 说明 | 示例 |
| --- | --- | --- | --- |
| `snapshot_id` | string | 本次快照批次 ID | `"daily_rising_1796644800"` |
| `query_window` | string | 榜单窗口标识 | `"daily_rising"` |
| `rank` | int | 当前榜单内排名（1 开始） | `1` |
| `repo_id` | int | 仓库数字 ID | `987654321` |
| `repo_name` | string | 仓库全名（兼作 Kafka Key） | `"example/awesome-ai"` |
| `owner_login` | string | 所有者用户名 | `"example"` |
| `owner_type` | string | 所有者类型（`User` / `Organization`） | `"Organization"` |
| `description` | string | 仓库简介（null 已转为空字符串） | `"An awesome project"` |
| `html_url` | string | 仓库页面 URL | `"https://github.com/example/awesome-ai"` |
| `language` | string | 主语言（null 已转为 `"Unknown"`） | `"Python"` |
| `topics` | list[string] | 仓库标签列表 | `["ai", "kafka"]` |
| `license_spdx` | string | 开源协议 SPDX ID（null 已转为 `"None"`） | `"MIT"` |
| `stargazers_count` | int | Star 数 | `1250` |
| `forks_count` | int | Fork 数 | `180` |
| `open_issues_count` | int | 未关闭 Issue 数 | `14` |
| `watchers_count` | int | Watch 数 | `1250` |
| `default_branch` | string | 默认分支 | `"main"` |
| `created_at` | string | 创建时间 | `"2026-12-06T08:00:00Z"` |
| `updated_at` | string | 最近更新时间 | `"2026-12-07T11:50:00Z"` |
| `pushed_at` | string | 最近推送时间 | `"2026-12-07T11:55:00Z"` |
| `collected_at` | string | 快照采集 UTC 时间 | `"2026-12-07T12:00:00Z"` |
| `collected_ts_ms` | int | 快照采集 UTC 毫秒时间戳 | `1796644800000` |

---

## 4. 运行单元测试

```powershell
uv run pytest -v
```
