# GitHub Pulse · Real-Time GitHub HotList Big Data Dashboard

[![License: MIT](https://img.shields.io/badge/License-MIT-black.svg)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-blue.svg)
![Apache Flink 2.3.1](https://img.shields.io/badge/Flink-2.3.1-E6526F.svg)
![Apache Spark 4.3.0](https://img.shields.io/badge/Spark-4.3.0-E25A1C.svg)
![Kafka 4.x KRaft](https://img.shields.io/badge/Kafka-4.x%20KRaft-231F20.svg)

[简体中文](README.md) | **English**

An end-to-end real-time + batch big data analytics platform built on **GitHub REST API → Kafka → Apache Flink → HDFS / MySQL → Apache Spark → FastAPI Dashboard**. It supports **real-time daily leaderboards (refreshed every 5 minutes, auto-reset at 00:00)**, **Weekly / Monthly / Yearly rankings**, **dual-mode Bot filtering**, **Rising Stars (`stars_per_day`)**, **programming language ecosystems**, **trending topics**, and **Flink pipeline health monitoring**.

![GitHub Pulse 4.0 Hero: Interactive 3D Dotted Globe and Live Odometer Counter](docs/assets/dashboard-preview.png)

---

## 1. GitHub Pulse 4.0 Interactive Storytelling Dashboard & Motion Highlights

Built with **React 18 + TypeScript + Vite single-file bundling + Canvas / SVG / ECharts**, the GitHub Pulse 4.0 frontend turns live open-source telemetry into a **reversible, scroll-driven data storytelling experience**:

- **Scroll-Driven Choreography (Reversible Transitions)**: Six pinned stages map zoom, fade, and chapter transitions continuously to scroll progress. Scrolling backward replays every transition in reverse, with automatic `prefers-reduced-motion` fallback for accessibility.
- **Interactive 3D Dotted Globe & Mechanical Odometer Counters**: A real-time Canvas dotted globe rendered from Natural Earth coastlines supports **pointer drag-to-rotate** and pause/resume controls, paired with mechanical rolling digit counters (`OdometerNumber` / `RollingNumber`).
- **Three-Beat Kafka → Flink Particle Flow Engine**: Scrolling smoothly morphs the globe into a live particle stream: *Event Ingestion → Bot Filtering Gate → 5-Category Color-Coded Fan-Out*. Toggling **Filter Bots** immediately updates particle routing and re-ranks the leaderboard.
- **3D Stacked Card Deck + Generative Per-Repo Sculptures + 3D Card Flip**: Navigate top repositories via scroll wheel, arrow keys, or clicks with a fanned `lift-card` draw animation. Each repository hashes deterministically to its own 60fps rotating 3D parametric torus-knot sculpture (automatically idling when off-screen or hidden), and clicking the active card triggers a 3D `rotateY` flip revealing the activity mix bar and ECharts momentum sparkline.
- **Concentric SVG Language Orbit & Cross-Filtering**: Six concentric dotted arcs draw in staggered sequence on viewport entry; hovering or selecting any language cross-filters the Rising Stars sparklines and Trending Topics in real time.
- **Live ECG PulseTrace & Timeline Playback**: The dual-axis momentum chart embeds an animated ECG pulse trace and supports one-click **Time Playback**, mouse/keyboard scrubbing, and instant jumps to key milestones.

### 16:9 Full-Screen Chapter Previews

| Kafka → Flink Event Flow Particle Engine (5 Event Categories) | 3D Stacked Card Deck & Generative Parametric Sculptures |
| --- | --- |
| ![Event Flow Particle Engine](docs/assets/preview-flow.png) | ![3D Stacked Card Deck Front](docs/assets/preview-ranking-front.png) |

| 3D Card Flip: Activity Mix & ECharts Momentum Curve | Concentric Language Orbit, Rising Stars & Cross-Filtering |
| --- | --- |
| ![3D Card Flip Back](docs/assets/preview-ranking-back.png) | ![Concentric Language Orbit and Rising Stars](docs/assets/preview-ecosystem.png) |

**Dual-Axis Momentum Plot, ECG PulseTrace & Timeline Playback:**

![Dual-Axis Momentum Plot and Timeline Playback](docs/assets/preview-trend.png)

---

## 2. System Architecture

```text
GitHub REST API (/events & /search/repositories)
        │
        ▼
[collector] (Python + uv, ETag incremental polling + in-memory dedup)
        │
        ▼
Apache Kafka 4.x KRaft (github-events / github-hot-repos)
        │
        ▼
[flink-job] (Flink 2.3.1 streaming ETL + 24h state dedup + dirty-record isolation)
   ├── Branch A: HDFS / Shared Storage DWD Layer (dt=YYYY-MM-DD/hr=HH)
   │                │
   │                ▼
   │          [spark-job] (Spark 4.3.0 DWD -> DWS daily Parquet -> Week/Month/Year ADS + TTL compaction)
   │                │
   └── Branch B: Real-Time Daily Ranking (00:00 reset, 5-min refresh) ──► MySQL 8.4 (13 ADS tables)
                                                                               │
                                                                               ▼
                                                 [dashboard] (FastAPI + React 18 / Vite / ECharts 4.0)
```

---

## 3. Three Quick-Start Deployment Options

### Option 1: 30-Second Zero-Dependency Preview (`DEMO_MODE`)

Preview the full 4.0 dashboard and interactive animations without starting Kafka, Flink, or MySQL:

```bash
cd dashboard
cp .env.example .env
# Change DEMO_MODE=false to DEMO_MODE=true in .env
uv sync
uv run github-dashboard
```

Open in your browser: `http://127.0.0.1:8000`

---

### Option 2: Full-Stack Docker Compose Deployment (Recommended)

With Docker and Docker Compose installed, one command starts **MySQL 8.4 + Kafka KRaft + Python Collector + Flink 2.3.1 + Spark 4.3.0 + Web Dashboard**:

```bash
cp .env.example .env
# Set three distinct random passwords in .env:
#   MYSQL_ROOT_PASSWORD, MYSQL_PASSWORD, DASHBOARD_MYSQL_PASSWORD
# Setting GITHUB_TOKEN is strongly recommended for higher GitHub public API rate limits
docker compose up -d --build
```

The dashboard binds to `127.0.0.1` on the host by default. For public exposure, place an HTTPS reverse proxy in front of it. The `/api/health` endpoint returns `503` whenever MySQL metrics, Flink checkpoints, or pipeline data freshness degrade.

Once running:
- **Real-Time Visualization Dashboard**: `http://localhost:8000`
- Flink, MySQL, Kafka, and ZooKeeper communicate over the internal Compose network; expose admin consoles only over a private network or authenticated reverse proxy.

Follow collector and compute logs:
```bash
docker compose logs -f collector flink-submitter spark-batch dashboard
```

---

> **Note on GitHub `/events` Sampling**: GitHub `/events` is a public sampled event feed. The collector polls up to 3 pages per cycle while respecting upstream poll intervals, and daily rankings refresh every 5 minutes. Upstream delivery delay from GitHub can occasionally reach several hours. Unacknowledged events are persisted in the `collector_state` volume and retried automatically once Kafka recovers.

#### Upgrading from Earlier Compose Releases

1. Back up your MySQL data and volumes, and take a verified Flink savepoint under the `github_data` mount path so the upgraded job can read it.
2. For an existing MySQL volume, keep the database name and current passwords, and configure the read-only dashboard user. Since `/docker-entrypoint-initdb.d` only runs on empty volumes, run `docker compose exec -T mysql bash /docker-entrypoint-initdb.d/03_dashboard_reader.sh` after starting MySQL.
3. On the first migration run, set `FLINK_RESTORE_PATH` to the verified savepoint path (e.g. `file:///data/github/savepoints/<savepoint>`), verify Kafka offsets, Flink checkpoints, and rankings, then clear that one-time setting. Keep `github_data` and both ZooKeeper volumes for subsequent JobManager recovery.

### Option 3: Multi-Node Distributed Cluster Deployment (VMware / Bare Metal)

Designed for capstone projects, cluster labs, and production-style deployments (1 Master running NameNode/Flink/Spark/MySQL + 3 Workers running DataNodes/Kafka KRaft). See [docs/cluster-deploy.md](docs/cluster-deploy.md) for the complete guide.

---

## 4. Repository Structure

| Directory | Description | Core Stack |
| --- | --- | --- |
| `collector/` | Incremental GitHub API collector with ETag caching, rate-limit protection, and Dry-Run mode | Python 3.12, `uv`, `confluent-kafka`, `httpx` |
| `flink-job/` | Streaming cleaning, 24h keyed-state deduplication, dirty-record isolation, 5-min daily ranking & 00:00 reset | Java 17, Flink 2.3.1, Kafka Connector, FileSink |
| `spark-job/` | DWD → DWS daily Parquet rollups for Weekly/Monthly/Yearly rankings, plus lossless HDFS small-file compaction & layered TTL maintenance | Java 17, Spark 4.3.0 SQL, Parquet, MySQL JDBC |
| `dashboard/` | GitHub Pulse 4.0 storytelling dashboard backend & frontend (supports `DEMO_MODE` and offline fallback) | FastAPI, Uvicorn, PyMySQL, React 18, Vite, ECharts |
| `deploy/` | Dockerfiles, MySQL initialization DDLs, and container entrypoint scripts for Docker Compose | Docker, MySQL 8.4, Kafka 4.0 |
| `docs/` | Multi-node cluster deployment guide and 16:9 preview screenshots | Markdown |

---

## 5. Data Warehouse Model (13 Core MySQL Tables)

- **Real-Time Layer (Flink, refreshed every 5 minutes, reset at 00:00)**:
  - `ads_github_daily_ranking` (dual `bot_filtered` modes: humans-only & all-events)
  - `ads_github_daily_overview` (total/human/bot events, Stars/Forks, 5 event categories)
  - `ads_github_daily_trend_5m` (5-minute intraday time series)
  - `ads_github_daily_language_stats` (real-time programming language distribution)
  - `ads_github_rising_repos` (Rising Stars ranked by `stars_per_day`)
  - `ads_github_daily_topic_stats` (Top 20 trending GitHub topics)
  - `ads_flink_pipeline_metrics` (active HDFS partition, dedup hit rate, dirty record count)
- **Periodic Layer (Spark, Weekly / Monthly / Yearly rollups via DWS)**:
  - `ads_github_period_ranking`, `ads_github_period_language_stats`, `ads_github_period_overview`, `ads_github_period_rising_repos`, `ads_github_period_topic_stats`, `ads_github_period_daily_trend`

---

## 6. Frontend Build

The 4.0 frontend source (React 18 + Vite + ECharts) lives in `dashboard/frontend/` and compiles into a single self-contained bundle at `dashboard/static/index.html`. After editing the frontend, run `npm ci && npm run build` inside `dashboard/frontend/` and commit the updated `dashboard/static/index.html`.

## 7. License

This project is open-sourced under the [MIT License](LICENSE).
