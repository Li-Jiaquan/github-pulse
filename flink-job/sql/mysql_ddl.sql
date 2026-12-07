-- =====================================================================
-- GitHub 热榜实时大屏 MySQL 8.4.13 建表脚本
-- 由 Flink 实时作业每 5 分钟自动 Upsert 更新，每日 00:00 自动开启新 stat_date
-- =====================================================================

CREATE DATABASE IF NOT EXISTS github_hotlist
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE github_hotlist;

-- 1. 实时天排行榜表（支持过滤 Bot / 不过滤 Bot 双口径，每天 0:00 重置）
CREATE TABLE IF NOT EXISTS ads_github_daily_ranking (
    stat_date        VARCHAR(10)  NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    bot_filtered     TINYINT(1)   NOT NULL DEFAULT 1 COMMENT '1=过滤Bot, 0=含Bot',
    rank_no          INT          NOT NULL COMMENT '当日排名 (1..N)',
    repo_id          BIGINT       NOT NULL COMMENT '仓库 ID',
    repo_name        VARCHAR(255) NOT NULL COMMENT '仓库全名 owner/repo',
    repo_owner       VARCHAR(128) NOT NULL COMMENT '仓库所有者',
    repo_short_name  VARCHAR(128) NOT NULL COMMENT '仓库短名称',
    repo_url         VARCHAR(512) NOT NULL COMMENT 'GitHub 地址',
    language         VARCHAR(64)  NOT NULL DEFAULT 'Unknown' COMMENT '主编程语言',
    total_heat_score DOUBLE       NOT NULL COMMENT '当日累计热度总分',
    total_events     BIGINT       NOT NULL COMMENT '当日累计事件数',
    star_events      BIGINT       NOT NULL COMMENT '当日 Watch/Star 数',
    fork_events      BIGINT       NOT NULL COMMENT '当日 Fork 数',
    pr_events        BIGINT       NOT NULL COMMENT '当日 PR 数',
    issue_events     BIGINT       NOT NULL COMMENT '当日 Issue 数',
    push_events      BIGINT       NOT NULL COMMENT '当日 Push 数',
    release_events   BIGINT       NOT NULL COMMENT '当日 Release 数',
    total_commits    BIGINT       NOT NULL COMMENT '当日累计 Commit 数',
    updated_at       VARCHAR(32)  NOT NULL COMMENT '最近刷新 UTC 时间',
    updated_ts_ms    BIGINT       NOT NULL COMMENT '最近刷新毫秒时间戳',
    PRIMARY KEY (stat_date, bot_filtered, rank_no),
    INDEX idx_repo_name (stat_date, repo_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 实时天排行榜';

-- 2. 实时每日全站概览表（含 Star/Fork 单独计数，每天 0:00 重置）
CREATE TABLE IF NOT EXISTS ads_github_daily_overview (
    stat_date              VARCHAR(10) NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    total_events           BIGINT      NOT NULL COMMENT '当日总事件数',
    human_events           BIGINT      NOT NULL COMMENT '人类开发者事件数',
    bot_events             BIGINT      NOT NULL COMMENT 'Bot 机器人事件数',
    star_events            BIGINT      NOT NULL COMMENT '当日 Star 事件数',
    fork_events            BIGINT      NOT NULL COMMENT '当日 Fork 事件数',
    engagement_events      BIGINT      NOT NULL COMMENT '互动类事件 (Watch/Fork)',
    code_events            BIGINT      NOT NULL COMMENT '代码类事件 (Push/Create)',
    collaboration_events   BIGINT      NOT NULL COMMENT '协作类事件 (PR/Issue)',
    release_events         BIGINT      NOT NULL COMMENT '发布类事件 (Release)',
    other_events           BIGINT      NOT NULL COMMENT '其他事件',
    total_heat_score       DOUBLE      NOT NULL COMMENT '全站累计热度分',
    active_repo_count      BIGINT      NOT NULL COMMENT '当日活跃仓库去重数',
    avg_ingest_latency_ms  DOUBLE      NOT NULL COMMENT '平均采集延迟 (ms)',
    updated_at             VARCHAR(32) NOT NULL COMMENT '最近刷新 UTC 时间',
    updated_ts_ms          BIGINT      NOT NULL COMMENT '最近刷新毫秒时间戳',
    PRIMARY KEY (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 实时每日概览';

-- 3. 24 小时每 5 分钟实时走势表（驱动折线图、Sparkline 与较昨日同时刻环比）
CREATE TABLE IF NOT EXISTS ads_github_daily_trend_5m (
    stat_date         VARCHAR(10) NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    bucket_time       VARCHAR(5)  NOT NULL COMMENT '时间桶 HH:mm (如 22:45)',
    total_events      BIGINT      NOT NULL COMMENT '截至该时刻当日累计事件数',
    human_events      BIGINT      NOT NULL COMMENT '截至该时刻人类事件数',
    bot_events        BIGINT      NOT NULL COMMENT '截至该时刻 Bot 事件数',
    star_events       BIGINT      NOT NULL COMMENT '截至该时刻 Star 数',
    fork_events       BIGINT      NOT NULL COMMENT '截至该时刻 Fork 数',
    total_heat_score  DOUBLE      NOT NULL COMMENT '截至该时刻累计热度总分',
    active_repo_count BIGINT      NOT NULL COMMENT '截至该时刻活跃仓库数',
    updated_at        VARCHAR(32) NOT NULL COMMENT '刷新 UTC 时间',
    updated_ts_ms     BIGINT      NOT NULL COMMENT '刷新毫秒时间戳',
    PRIMARY KEY (stat_date, bucket_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 24小时5分钟实时走势';

-- 4. 实时热门编程语言分布表
CREATE TABLE IF NOT EXISTS ads_github_daily_language_stats (
    stat_date         VARCHAR(10) NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    rank_no           INT         NOT NULL COMMENT '语言排名',
    language          VARCHAR(64) NOT NULL COMMENT '编程语言',
    repo_count        BIGINT      NOT NULL COMMENT '热门仓库数',
    total_stars       BIGINT      NOT NULL COMMENT '累计 Star 总数',
    total_forks       BIGINT      NOT NULL COMMENT '累计 Fork 总数',
    avg_stars_per_day DOUBLE      NOT NULL COMMENT '平均日均涨星',
    updated_at        VARCHAR(32) NOT NULL COMMENT '刷新 UTC 时间',
    updated_ts_ms     BIGINT      NOT NULL COMMENT '刷新毫秒时间戳',
    PRIMARY KEY (stat_date, rank_no),
    INDEX idx_daily_lang (stat_date, language)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 实时编程语言分布';

-- 5. 实时黑马新星榜（按日均涨星 stars_per_day 排序）
CREATE TABLE IF NOT EXISTS ads_github_rising_repos (
    stat_date          VARCHAR(10)  NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    rank_no            INT          NOT NULL COMMENT '新星榜排名',
    repo_id            BIGINT       NOT NULL COMMENT '仓库 ID',
    repo_name          VARCHAR(255) NOT NULL COMMENT '仓库全名',
    repo_url           VARCHAR(512) NOT NULL COMMENT 'GitHub 地址',
    language           VARCHAR(64)  NOT NULL COMMENT '主编程语言',
    description        VARCHAR(512) NOT NULL COMMENT '仓库简介',
    stargazers_count   BIGINT       NOT NULL COMMENT '总 Star 数',
    forks_count        BIGINT       NOT NULL COMMENT '总 Fork 数',
    fork_to_star_ratio DOUBLE       NOT NULL COMMENT 'Fork/Star 比率',
    repo_age_days      BIGINT       NOT NULL COMMENT '建库天数',
    stars_per_day      DOUBLE       NOT NULL COMMENT '日均涨星速度',
    updated_at         VARCHAR(32)  NOT NULL COMMENT '刷新 UTC 时间',
    updated_ts_ms      BIGINT       NOT NULL COMMENT '刷新毫秒时间戳',
    PRIMARY KEY (stat_date, rank_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 实时黑马新星榜';

-- 6. 实时热门开源 Topic 标签 Top 20
CREATE TABLE IF NOT EXISTS ads_github_daily_topic_stats (
    stat_date     VARCHAR(10)  NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    rank_no       INT          NOT NULL COMMENT 'Topic 排名',
    topic         VARCHAR(128) NOT NULL COMMENT 'Topic 标签',
    repo_count    BIGINT       NOT NULL COMMENT '关联仓库数',
    total_stars   BIGINT       NOT NULL COMMENT '累计 Star 数',
    updated_at    VARCHAR(32)  NOT NULL COMMENT '刷新 UTC 时间',
    updated_ts_ms BIGINT       NOT NULL COMMENT '刷新毫秒时间戳',
    PRIMARY KEY (stat_date, rank_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 实时热门 Topic 标签';

-- 7. Flink 实时链路健康与数据质量表
CREATE TABLE IF NOT EXISTS ads_flink_pipeline_metrics (
    stat_date                VARCHAR(10) NOT NULL COMMENT '统计日期 YYYY-MM-DD',
    current_partition        VARCHAR(64) NOT NULL COMMENT '当前写入分区 dt=... / hr=...',
    events_received          BIGINT      NOT NULL COMMENT '进入去重算子事件总数',
    events_passed            BIGINT      NOT NULL COMMENT '去重后通过事件数',
    events_duplicate_dropped BIGINT      NOT NULL COMMENT '重复拦截事件数',
    dirty_record_count       BIGINT      NOT NULL COMMENT '脏数据隔离条数',
    dedup_hit_rate_pct       DOUBLE      NOT NULL COMMENT '有效事件通过率 (%)',
    updated_at               VARCHAR(32) NOT NULL COMMENT '刷新 UTC 时间',
    updated_ts_ms            BIGINT      NOT NULL COMMENT '刷新毫秒时间戳',
    PRIMARY KEY (stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='Flink 实时链路健康监控';
