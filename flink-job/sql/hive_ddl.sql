-- =====================================================================
-- GitHub 热榜大数据清洗层 (DWD) Hive 4.2.1 建表与统计分析 SQL
-- 对接 HDFS 路径：/data/github/dwd/ (由 Flink FileSink 按 dt/hr 分区写入)
-- =====================================================================

CREATE DATABASE IF NOT EXISTS github_dwd;
USE github_dwd;

-- 1. 清洗后的实时事件明细表
CREATE EXTERNAL TABLE IF NOT EXISTS dwd_github_events (
    event_id          STRING,
    event_type        STRING,
    event_category    STRING,
    action            STRING,
    repo_id           BIGINT,
    repo_name         STRING,
    repo_owner        STRING,
    repo_short_name   STRING,
    repo_url          STRING,
    actor_id          BIGINT,
    actor_login       STRING,
    is_bot            BOOLEAN,
    org_login         STRING,
    is_public         BOOLEAN,
    event_time        STRING,
    event_ts_ms       BIGINT,
    collected_at      STRING,
    collected_ts_ms   BIGINT,
    ingest_latency_ms BIGINT,
    commit_count      INT,
    ref               STRING,
    branch_or_tag     STRING,
    pr_number         INT,
    pr_merged         BOOLEAN,
    issue_number      INT,
    forkee_full_name  STRING,
    release_tag       STRING,
    heat_weight       DOUBLE,
    cleaned_at        STRING
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS JSONFILE
LOCATION '/data/github/dwd/dwd_github_events';

-- 2. 清洗后的热门仓库榜单快照表
CREATE EXTERNAL TABLE IF NOT EXISTS dwd_github_hot_repos (
    snapshot_id        STRING,
    query_window       STRING,
    rank               INT,
    repo_id            BIGINT,
    repo_name          STRING,
    repo_owner         STRING,
    repo_short_name    STRING,
    owner_login        STRING,
    owner_type         STRING,
    description        STRING,
    html_url           STRING,
    language           STRING,
    topics_csv         STRING,
    topic_count        INT,
    license_spdx       STRING,
    stargazers_count   BIGINT,
    forks_count        BIGINT,
    open_issues_count  BIGINT,
    watchers_count     BIGINT,
    default_branch     STRING,
    fork_to_star_ratio DOUBLE,
    issue_to_star_ratio DOUBLE,
    repo_age_days      BIGINT,
    stars_per_day      DOUBLE,
    created_at         STRING,
    updated_at         STRING,
    pushed_at          STRING,
    collected_at       STRING,
    collected_ts_ms    BIGINT,
    cleaned_at         STRING
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS JSONFILE
LOCATION '/data/github/dwd/dwd_github_hot_repos';

-- 3. 脏数据审计表
CREATE EXTERNAL TABLE IF NOT EXISTS dwd_github_dirty_records (
    source_topic   STRING,
    error_reason   STRING,
    raw_payload    STRING,
    rejected_at    STRING,
    rejected_ts_ms BIGINT
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS JSONFILE
LOCATION '/data/github/dwd/dwd_github_dirty_records';

-- 每次新增分区后执行修复以加载新分区目录：
-- MSCK REPAIR TABLE github_dwd.dwd_github_events;
-- MSCK REPAIR TABLE github_dwd.dwd_github_hot_repos;
-- MSCK REPAIR TABLE github_dwd.dwd_github_dirty_records;


-- =====================================================================
-- 4. Flink 实时统计输出表（ADS 层：天排行榜 & 每日概览，每 5 分钟刷新、00:00 重置）
-- =====================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS ads_github_daily_ranking (
    stat_date         STRING,
    rank              INT,
    repo_id           BIGINT,
    repo_name         STRING,
    repo_owner        STRING,
    repo_short_name   STRING,
    repo_url          STRING,
    total_heat_score  DOUBLE,
    total_events      BIGINT,
    star_events       BIGINT,
    fork_events       BIGINT,
    pr_events         BIGINT,
    issue_events      BIGINT,
    push_events       BIGINT,
    release_events    BIGINT,
    total_commits     BIGINT,
    updated_at        STRING,
    updated_ts_ms     BIGINT
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS JSONFILE
LOCATION '/data/github/dwd/ads_github_daily_ranking';

CREATE EXTERNAL TABLE IF NOT EXISTS ads_github_daily_overview (
    stat_date              STRING,
    total_events           BIGINT,
    human_events           BIGINT,
    bot_events             BIGINT,
    engagement_events      BIGINT,
    code_events            BIGINT,
    collaboration_events   BIGINT,
    release_events         BIGINT,
    other_events           BIGINT,
    total_heat_score       DOUBLE,
    active_repo_count      BIGINT,
    avg_ingest_latency_ms  DOUBLE,
    updated_at             STRING,
    updated_ts_ms          BIGINT
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS JSONFILE
LOCATION '/data/github/dwd/ads_github_daily_overview';

-- 5. 周/月/年周期榜单汇总表（由 Hive/Spark 定期基于 dwd_github_events 计算写入）
CREATE TABLE IF NOT EXISTS ads_github_period_ranking (
    period_type       STRING,   -- 'WEEK' | 'MONTH' | 'YEAR'
    period_key        STRING,   -- 如 '2026-W50' | '2026-12' | '2026'
    rank_no           INT,
    repo_name         STRING,
    repo_url          STRING,
    total_events      BIGINT,
    star_events       BIGINT,
    fork_events       BIGINT,
    pr_events         BIGINT,
    push_events       BIGINT,
    release_events    BIGINT,
    total_heat_score  DOUBLE
)
STORED AS PARQUET;


-- =====================================================================
-- 周榜 / 月榜 / 年榜统计 SQL（基于 HDFS 上的 dwd_github_events 明细层）
-- =====================================================================

-- [周榜] 最近一个自然周 Top 50 排行榜（按年-周，如 2026-W50）
INSERT OVERWRITE TABLE github_dwd.ads_github_period_ranking
SELECT
    'WEEK' AS period_type,
    DATE_FORMAT(dt, 'YYYY-ww') AS period_key,
    ROW_NUMBER() OVER (ORDER BY SUM(heat_weight) DESC, SUM(CASE WHEN event_type = 'WatchEvent' THEN 1 ELSE 0 END) DESC) AS rank_no,
    repo_name,
    MAX(repo_url) AS repo_url,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type = 'WatchEvent' THEN 1 ELSE 0 END) AS star_events,
    SUM(CASE WHEN event_type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
    SUM(CASE WHEN event_type = 'PullRequestEvent' THEN 1 ELSE 0 END) AS pr_events,
    SUM(CASE WHEN event_type = 'PushEvent' THEN 1 ELSE 0 END) AS push_events,
    SUM(CASE WHEN event_type = 'ReleaseEvent' THEN 1 ELSE 0 END) AS release_events,
    ROUND(SUM(heat_weight), 2) AS total_heat_score
FROM github_dwd.dwd_github_events
WHERE dt >= DATE_SUB(CURRENT_DATE(), 7)
  AND is_bot = FALSE
GROUP BY DATE_FORMAT(dt, 'YYYY-ww'), repo_name
ORDER BY total_heat_score DESC
LIMIT 50;

-- [月榜] 指定月份 Top 50 排行榜（例如 '2026-12'）
SELECT
    'MONTH' AS period_type,
    SUBSTR(dt, 1, 7) AS period_key,
    ROW_NUMBER() OVER (ORDER BY SUM(heat_weight) DESC) AS rank_no,
    repo_name,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type = 'WatchEvent' THEN 1 ELSE 0 END) AS star_events,
    SUM(CASE WHEN event_type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
    ROUND(SUM(heat_weight), 2) AS total_heat_score
FROM github_dwd.dwd_github_events
WHERE SUBSTR(dt, 1, 7) = '2026-12'
  AND is_bot = FALSE
GROUP BY SUBSTR(dt, 1, 7), repo_name
ORDER BY total_heat_score DESC
LIMIT 50;

-- [年榜] 指定年份 Top 100 排行榜（例如 '2026'）
SELECT
    'YEAR' AS period_type,
    SUBSTR(dt, 1, 4) AS period_key,
    ROW_NUMBER() OVER (ORDER BY SUM(heat_weight) DESC) AS rank_no,
    repo_name,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type = 'WatchEvent' THEN 1 ELSE 0 END) AS star_events,
    SUM(CASE WHEN event_type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
    ROUND(SUM(heat_weight), 2) AS total_heat_score
FROM github_dwd.dwd_github_events
WHERE SUBSTR(dt, 1, 4) = '2026'
  AND is_bot = FALSE
GROUP BY SUBSTR(dt, 1, 4), repo_name
ORDER BY total_heat_score DESC
LIMIT 100;


-- =====================================================================
-- 常用统计分析 SQL 示例
-- =====================================================================

-- [分析 1] 指定日期/小时的 GitHub 实时热度 Top 20 仓库（过滤机器人）
SELECT
    repo_name,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type = 'WatchEvent' THEN 1 ELSE 0 END) AS star_events,
    SUM(CASE WHEN event_type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
    ROUND(SUM(heat_weight), 2) AS total_heat_score
FROM github_dwd.dwd_github_events
WHERE dt = '2026-12-07'
  AND is_bot = FALSE
GROUP BY repo_name
ORDER BY total_heat_score DESC
LIMIT 20;

-- [分析 2] 各事件类别与 Bot/人类开发者活跃占比
SELECT
    event_category,
    is_bot,
    COUNT(*) AS event_cnt,
    ROUND(AVG(ingest_latency_ms), 1) AS avg_ingest_latency_ms
FROM github_dwd.dwd_github_events
WHERE dt = '2026-12-07'
GROUP BY event_category, is_bot
ORDER BY event_cnt DESC;

-- [分析 3] 热门榜单编程语言分布统计（取最新快照）
WITH latest_snapshot AS (
    SELECT MAX(collected_ts_ms) AS max_ts
    FROM github_dwd.dwd_github_hot_repos
    WHERE dt = '2026-12-07' AND query_window = 'daily_rising'
)
SELECT
    r.language,
    COUNT(*) AS repo_count,
    SUM(r.stargazers_count) AS total_stars,
    ROUND(AVG(r.stars_per_day), 2) AS avg_stars_per_day
FROM github_dwd.dwd_github_hot_repos r
JOIN latest_snapshot l ON r.collected_ts_ms = l.max_ts
WHERE r.dt = '2026-12-07' AND r.query_window = 'daily_rising'
GROUP BY r.language
ORDER BY total_stars DESC;

-- [分析 4] 黑马新星仓库排行（按日均涨星速度 stars_per_day）
SELECT
    repo_name,
    language,
    stargazers_count,
    repo_age_days,
    stars_per_day,
    fork_to_star_ratio,
    topics_csv
FROM github_dwd.dwd_github_hot_repos
WHERE dt = '2026-12-07' AND query_window = 'daily_rising'
ORDER BY stars_per_day DESC
LIMIT 20;

-- [分析 5] 热门 Topic 词云统计
SELECT
    topic,
    COUNT(*) AS repo_cnt
FROM github_dwd.dwd_github_hot_repos
LATERAL VIEW EXPLODE(SPLIT(topics_csv, ',')) t AS topic
WHERE dt = '2026-12-07' AND topics_csv <> ''
GROUP BY topic
ORDER BY repo_cnt DESC
LIMIT 30;
