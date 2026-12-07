-- =====================================================================
-- GitHub 热榜周/月/年排行榜 MySQL 8.4.13 建表脚本
-- 由 Spark 4.3.0 统计作业按 (period_type, period_key) 事务覆盖写入
-- =====================================================================

CREATE DATABASE IF NOT EXISTS github_hotlist
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE github_hotlist;

-- 1. 周 / 月 / 年热榜排行榜表（支持过滤 Bot / 含 Bot 双口径）
CREATE TABLE IF NOT EXISTS ads_github_period_ranking (
    period_type       VARCHAR(16)  NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key        VARCHAR(32)  NOT NULL COMMENT '周期标识: 2026-W50 / 2026-12 / 2026',
    bot_filtered      TINYINT(1)   NOT NULL DEFAULT 1 COMMENT '1=过滤Bot, 0=含Bot',
    rank_no           INT          NOT NULL COMMENT '周期内排名',
    period_start_date VARCHAR(10)  NOT NULL COMMENT '周期开始日期 YYYY-MM-DD',
    period_end_date   VARCHAR(10)  NOT NULL COMMENT '周期结束日期 YYYY-MM-DD',
    repo_id           BIGINT       NOT NULL COMMENT '仓库 ID',
    repo_name         VARCHAR(255) NOT NULL COMMENT '仓库全名 owner/repo',
    repo_owner        VARCHAR(128) NOT NULL COMMENT '仓库所有者',
    repo_short_name   VARCHAR(128) NOT NULL COMMENT '仓库短名称',
    repo_url          VARCHAR(512) NOT NULL COMMENT 'GitHub 地址',
    language          VARCHAR(64)  NOT NULL COMMENT '主编程语言',
    description       VARCHAR(512) NOT NULL COMMENT '仓库简介',
    topics_csv        VARCHAR(512) NOT NULL COMMENT '标签 CSV',
    license_spdx      VARCHAR(64)  NOT NULL COMMENT '开源协议',
    latest_stars      BIGINT       NOT NULL COMMENT '最新快照 Star 总数',
    latest_forks      BIGINT       NOT NULL COMMENT '最新快照 Fork 总数',
    total_heat_score  DOUBLE       NOT NULL COMMENT '周期累计热度总分',
    total_events      BIGINT       NOT NULL COMMENT '周期累计事件数',
    star_events       BIGINT       NOT NULL COMMENT '周期 Watch/Star 事件数',
    fork_events       BIGINT       NOT NULL COMMENT '周期 Fork 事件数',
    pr_events         BIGINT       NOT NULL COMMENT '周期 PR 事件数',
    issue_events      BIGINT       NOT NULL COMMENT '周期 Issue 事件数',
    push_events       BIGINT       NOT NULL COMMENT '周期 Push 事件数',
    release_events    BIGINT       NOT NULL COMMENT '周期 Release 事件数',
    total_commits     BIGINT       NOT NULL COMMENT '周期累计 Commit 数',
    unique_actors     BIGINT       NOT NULL COMMENT '参与开发者去重数',
    active_days       BIGINT       NOT NULL COMMENT '周期内活跃天数',
    computed_at       VARCHAR(32)  NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key, bot_filtered, rank_no),
    INDEX idx_period_repo (period_type, period_key, repo_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年热榜排行榜';

-- 2. 周 / 月 / 年编程语言热度分布表（支持双口径）
CREATE TABLE IF NOT EXISTS ads_github_period_language_stats (
    period_type       VARCHAR(16) NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key        VARCHAR(32) NOT NULL COMMENT '周期标识',
    bot_filtered      TINYINT(1)  NOT NULL DEFAULT 1 COMMENT '1=过滤Bot, 0=含Bot',
    rank_no           INT         NOT NULL COMMENT '语言排名',
    language          VARCHAR(64) NOT NULL COMMENT '编程语言',
    repo_count        BIGINT      NOT NULL COMMENT '活跃仓库数',
    total_events      BIGINT      NOT NULL COMMENT '事件总数',
    star_events       BIGINT      NOT NULL COMMENT 'Star 事件数',
    fork_events       BIGINT      NOT NULL COMMENT 'Fork 事件数',
    total_heat_score  DOUBLE      NOT NULL COMMENT '热度总分',
    heat_share_pct    DOUBLE      NOT NULL COMMENT '热度占比 (%)',
    computed_at       VARCHAR(32) NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key, bot_filtered, rank_no),
    INDEX idx_period_lang (period_type, period_key, language)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年编程语言热度分布';

-- 3. 周 / 月 / 年全站概览表（含 5 类事件分类与 Star/Fork 单独计数）
CREATE TABLE IF NOT EXISTS ads_github_period_overview (
    period_type           VARCHAR(16) NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key            VARCHAR(32) NOT NULL COMMENT '周期标识',
    period_start_date     VARCHAR(10) NOT NULL COMMENT '周期开始日期',
    period_end_date       VARCHAR(10) NOT NULL COMMENT '周期结束日期',
    total_events          BIGINT      NOT NULL COMMENT '周期总事件数',
    human_events          BIGINT      NOT NULL COMMENT '人类开发者事件数',
    bot_events            BIGINT      NOT NULL COMMENT 'Bot 机器人事件数',
    star_events           BIGINT      NOT NULL COMMENT 'Star 事件数',
    fork_events           BIGINT      NOT NULL COMMENT 'Fork 事件数',
    engagement_events     BIGINT      NOT NULL COMMENT '互动类事件',
    code_events           BIGINT      NOT NULL COMMENT '代码类事件',
    collaboration_events  BIGINT      NOT NULL COMMENT '协作类事件',
    release_events        BIGINT      NOT NULL COMMENT '发布类事件',
    other_events          BIGINT      NOT NULL COMMENT '其他事件',
    total_heat_score      DOUBLE      NOT NULL COMMENT '周期总热度分',
    active_repo_count     BIGINT      NOT NULL COMMENT '活跃仓库去重数',
    unique_actor_count    BIGINT      NOT NULL COMMENT '活跃开发者去重数',
    avg_ingest_latency_ms DOUBLE      NOT NULL COMMENT '平均采集延迟 (ms)',
    computed_at           VARCHAR(32) NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年全站概览';

-- 4. 周 / 月 / 年黑马新星榜
CREATE TABLE IF NOT EXISTS ads_github_period_rising_repos (
    period_type        VARCHAR(16)  NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key         VARCHAR(32)  NOT NULL COMMENT '周期标识',
    rank_no            INT          NOT NULL COMMENT '新星榜排名',
    repo_id            BIGINT       NOT NULL COMMENT '仓库 ID',
    repo_name          VARCHAR(255) NOT NULL COMMENT '仓库全名',
    repo_url           VARCHAR(512) NOT NULL COMMENT 'GitHub 地址',
    language           VARCHAR(64)  NOT NULL COMMENT '主编程语言',
    description        VARCHAR(512) NOT NULL COMMENT '仓库简介',
    stargazers_count   BIGINT       NOT NULL COMMENT 'Star 总数',
    forks_count        BIGINT       NOT NULL COMMENT 'Fork 总数',
    fork_to_star_ratio DOUBLE       NOT NULL COMMENT 'Fork/Star 比率',
    repo_age_days      BIGINT       NOT NULL COMMENT '建库天数',
    stars_per_day      DOUBLE       NOT NULL COMMENT '日均涨星速度',
    computed_at        VARCHAR(32)  NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key, rank_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年黑马新星榜';

-- 5. 周 / 月 / 年热门开源 Topic 标签 Top 20
CREATE TABLE IF NOT EXISTS ads_github_period_topic_stats (
    period_type VARCHAR(16)  NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key  VARCHAR(32)  NOT NULL COMMENT '周期标识',
    rank_no     INT          NOT NULL COMMENT 'Topic 排名',
    topic       VARCHAR(128) NOT NULL COMMENT 'Topic 标签',
    repo_count  BIGINT       NOT NULL COMMENT '关联仓库数',
    total_stars BIGINT       NOT NULL COMMENT '累计 Star 数',
    computed_at VARCHAR(32)  NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key, rank_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年热门 Topic 标签';

-- 6. 周 / 月 / 年每日活跃趋势曲线表
CREATE TABLE IF NOT EXISTS ads_github_period_daily_trend (
    period_type        VARCHAR(16) NOT NULL COMMENT '周期类型: WEEK / MONTH / YEAR',
    period_key         VARCHAR(32) NOT NULL COMMENT '周期标识',
    stat_date          VARCHAR(10) NOT NULL COMMENT '日期 YYYY-MM-DD',
    total_events       BIGINT      NOT NULL COMMENT '当日总事件数',
    human_events       BIGINT      NOT NULL COMMENT '人类开发者事件数',
    bot_events         BIGINT      NOT NULL COMMENT 'Bot 机器人事件数',
    star_events        BIGINT      NOT NULL COMMENT '当日 Star 数',
    fork_events        BIGINT      NOT NULL COMMENT '当日 Fork 数',
    pr_events          BIGINT      NOT NULL COMMENT '当日 PR 数',
    push_events        BIGINT      NOT NULL COMMENT '当日 Push 数',
    active_repo_count  BIGINT      NOT NULL COMMENT '当日活跃仓库数',
    unique_actor_count BIGINT      NOT NULL COMMENT '当日活跃开发者数',
    total_heat_score   DOUBLE      NOT NULL COMMENT '当日热度总分',
    computed_at        VARCHAR(32) NOT NULL COMMENT '计算完成 UTC 时间',
    PRIMARY KEY (period_type, period_key, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='GitHub 周/月/年每日趋势曲线';
