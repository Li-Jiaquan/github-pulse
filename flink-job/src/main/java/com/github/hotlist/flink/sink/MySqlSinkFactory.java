package com.github.hotlist.flink.sink;

import com.github.hotlist.flink.config.JobConfig;
import com.github.hotlist.flink.model.DailyLanguageMetric;
import com.github.hotlist.flink.model.DailyOverviewMetric;
import com.github.hotlist.flink.model.DailyRepoMetric;
import com.github.hotlist.flink.model.DailyRisingRepoMetric;
import com.github.hotlist.flink.model.DailyTopicMetric;
import com.github.hotlist.flink.model.PipelineHealthMetric;

/**
 * Factory for MySQL 8.4 upsert sinks backing the real-time dashboard.
 */
public final class MySqlSinkFactory {

    private static final String UPSERT_DAILY_RANKING_SQL = """
            INSERT INTO ads_github_daily_ranking (
                stat_date, bot_filtered, rank_no, repo_id, repo_name, repo_owner, repo_short_name, repo_url,
                language, total_heat_score, total_events, star_events, fork_events, pr_events,
                issue_events, push_events, release_events, total_commits, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                repo_id = VALUES(repo_id),
                repo_name = VALUES(repo_name),
                repo_owner = VALUES(repo_owner),
                repo_short_name = VALUES(repo_short_name),
                repo_url = VALUES(repo_url),
                language = VALUES(language),
                total_heat_score = VALUES(total_heat_score),
                total_events = VALUES(total_events),
                star_events = VALUES(star_events),
                fork_events = VALUES(fork_events),
                pr_events = VALUES(pr_events),
                issue_events = VALUES(issue_events),
                push_events = VALUES(push_events),
                release_events = VALUES(release_events),
                total_commits = VALUES(total_commits),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_DAILY_OVERVIEW_SQL = """
            INSERT INTO ads_github_daily_overview (
                stat_date, total_events, human_events, bot_events, star_events, fork_events,
                engagement_events, code_events, collaboration_events, release_events, other_events,
                total_heat_score, active_repo_count, avg_ingest_latency_ms, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                total_events = VALUES(total_events),
                human_events = VALUES(human_events),
                bot_events = VALUES(bot_events),
                star_events = VALUES(star_events),
                fork_events = VALUES(fork_events),
                engagement_events = VALUES(engagement_events),
                code_events = VALUES(code_events),
                collaboration_events = VALUES(collaboration_events),
                release_events = VALUES(release_events),
                other_events = VALUES(other_events),
                total_heat_score = VALUES(total_heat_score),
                active_repo_count = VALUES(active_repo_count),
                avg_ingest_latency_ms = VALUES(avg_ingest_latency_ms),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_DAILY_TREND_5M_SQL = """
            INSERT INTO ads_github_daily_trend_5m (
                stat_date, bucket_time, total_events, human_events, bot_events,
                star_events, fork_events, total_heat_score, active_repo_count, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                total_events = VALUES(total_events),
                human_events = VALUES(human_events),
                bot_events = VALUES(bot_events),
                star_events = VALUES(star_events),
                fork_events = VALUES(fork_events),
                total_heat_score = VALUES(total_heat_score),
                active_repo_count = VALUES(active_repo_count),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_DAILY_LANGUAGE_SQL = """
            INSERT INTO ads_github_daily_language_stats (
                stat_date, rank_no, language, repo_count, total_stars, total_forks,
                avg_stars_per_day, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                language = VALUES(language),
                repo_count = VALUES(repo_count),
                total_stars = VALUES(total_stars),
                total_forks = VALUES(total_forks),
                avg_stars_per_day = VALUES(avg_stars_per_day),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_RISING_REPOS_SQL = """
            INSERT INTO ads_github_rising_repos (
                stat_date, rank_no, repo_id, repo_name, repo_url, language, description,
                stargazers_count, forks_count, fork_to_star_ratio, repo_age_days,
                stars_per_day, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                repo_id = VALUES(repo_id),
                repo_name = VALUES(repo_name),
                repo_url = VALUES(repo_url),
                language = VALUES(language),
                description = VALUES(description),
                stargazers_count = VALUES(stargazers_count),
                forks_count = VALUES(forks_count),
                fork_to_star_ratio = VALUES(fork_to_star_ratio),
                repo_age_days = VALUES(repo_age_days),
                stars_per_day = VALUES(stars_per_day),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_DAILY_TOPIC_SQL = """
            INSERT INTO ads_github_daily_topic_stats (
                stat_date, rank_no, topic, repo_count, total_stars, updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                topic = VALUES(topic),
                repo_count = VALUES(repo_count),
                total_stars = VALUES(total_stars),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private static final String UPSERT_PIPELINE_HEALTH_SQL = """
            INSERT INTO ads_flink_pipeline_metrics (
                stat_date, current_partition, events_received, events_passed,
                events_duplicate_dropped, dirty_record_count, dedup_hit_rate_pct,
                updated_at, updated_ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                current_partition = VALUES(current_partition),
                events_received = VALUES(events_received),
                events_passed = VALUES(events_passed),
                events_duplicate_dropped = VALUES(events_duplicate_dropped),
                dirty_record_count = VALUES(dirty_record_count),
                dedup_hit_rate_pct = VALUES(dedup_hit_rate_pct),
                updated_at = VALUES(updated_at),
                updated_ts_ms = VALUES(updated_ts_ms)
            """;

    private MySqlSinkFactory() {}

    public static MySqlUpsertSink<DailyRepoMetric> createDailyRankingSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_DAILY_RANKING_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setBoolean(2, r.isBotFiltered());
                    ps.setInt(3, r.getRank());
                    ps.setLong(4, r.getRepoId());
                    ps.setString(5, r.getRepoName());
                    ps.setString(6, r.getRepoOwner());
                    ps.setString(7, r.getRepoShortName());
                    ps.setString(8, r.getRepoUrl());
                    ps.setString(9, r.getLanguage());
                    ps.setDouble(10, r.getTotalHeatScore());
                    ps.setLong(11, r.getTotalEvents());
                    ps.setLong(12, r.getStarEvents());
                    ps.setLong(13, r.getForkEvents());
                    ps.setLong(14, r.getPrEvents());
                    ps.setLong(15, r.getIssueEvents());
                    ps.setLong(16, r.getPushEvents());
                    ps.setLong(17, r.getReleaseEvents());
                    ps.setLong(18, r.getTotalCommits());
                    ps.setString(19, r.getUpdatedAt());
                    ps.setLong(20, r.getUpdatedTsMs());
                },
                50
        );
    }

    public static MySqlUpsertSink<DailyOverviewMetric> createDailyOverviewSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_DAILY_OVERVIEW_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setLong(2, r.getTotalEvents());
                    ps.setLong(3, r.getHumanEvents());
                    ps.setLong(4, r.getBotEvents());
                    ps.setLong(5, r.getStarEvents());
                    ps.setLong(6, r.getForkEvents());
                    ps.setLong(7, r.getEngagementEvents());
                    ps.setLong(8, r.getCodeEvents());
                    ps.setLong(9, r.getCollaborationEvents());
                    ps.setLong(10, r.getReleaseEvents());
                    ps.setLong(11, r.getOtherEvents());
                    ps.setDouble(12, r.getTotalHeatScore());
                    ps.setLong(13, r.getActiveRepoCount());
                    ps.setDouble(14, r.getAvgIngestLatencyMs());
                    ps.setString(15, r.getUpdatedAt());
                    ps.setLong(16, r.getUpdatedTsMs());
                },
                10
        );
    }

    public static MySqlUpsertSink<DailyOverviewMetric> createDailyTrend5mSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_DAILY_TREND_5M_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setString(2, r.getBucketTime());
                    ps.setLong(3, r.getTotalEvents());
                    ps.setLong(4, r.getHumanEvents());
                    ps.setLong(5, r.getBotEvents());
                    ps.setLong(6, r.getStarEvents());
                    ps.setLong(7, r.getForkEvents());
                    ps.setDouble(8, r.getTotalHeatScore());
                    ps.setLong(9, r.getActiveRepoCount());
                    ps.setString(10, r.getUpdatedAt());
                    ps.setLong(11, r.getUpdatedTsMs());
                },
                10
        );
    }

    public static MySqlUpsertSink<DailyLanguageMetric> createDailyLanguageSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_DAILY_LANGUAGE_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setInt(2, r.getRank());
                    ps.setString(3, r.getLanguage());
                    ps.setLong(4, r.getRepoCount());
                    ps.setLong(5, r.getTotalStars());
                    ps.setLong(6, r.getTotalForks());
                    ps.setDouble(7, r.getAvgStarsPerDay());
                    ps.setString(8, r.getUpdatedAt());
                    ps.setLong(9, r.getUpdatedTsMs());
                },
                30
        );
    }

    public static MySqlUpsertSink<DailyRisingRepoMetric> createDailyRisingReposSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_RISING_REPOS_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setInt(2, r.getRank());
                    ps.setLong(3, r.getRepoId());
                    ps.setString(4, r.getRepoName());
                    ps.setString(5, r.getRepoUrl());
                    ps.setString(6, r.getLanguage());
                    ps.setString(7, r.getDescription());
                    ps.setLong(8, r.getStargazersCount());
                    ps.setLong(9, r.getForksCount());
                    ps.setDouble(10, r.getForkToStarRatio());
                    ps.setLong(11, r.getRepoAgeDays());
                    ps.setDouble(12, r.getStarsPerDay());
                    ps.setString(13, r.getUpdatedAt());
                    ps.setLong(14, r.getUpdatedTsMs());
                },
                30
        );
    }

    public static MySqlUpsertSink<DailyTopicMetric> createDailyTopicSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_DAILY_TOPIC_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setInt(2, r.getRank());
                    ps.setString(3, r.getTopic());
                    ps.setLong(4, r.getRepoCount());
                    ps.setLong(5, r.getTotalStars());
                    ps.setString(6, r.getUpdatedAt());
                    ps.setLong(7, r.getUpdatedTsMs());
                },
                30
        );
    }

    public static MySqlUpsertSink<PipelineHealthMetric> createPipelineHealthSink(JobConfig config) {
        return new MySqlUpsertSink<>(
                config.getMysqlUrl(),
                config.getMysqlUser(),
                config.getMysqlPassword(),
                UPSERT_PIPELINE_HEALTH_SQL,
                (ps, r) -> {
                    ps.setString(1, r.getStatDate());
                    ps.setString(2, r.getCurrentPartition());
                    ps.setLong(3, r.getEventsReceived());
                    ps.setLong(4, r.getEventsPassed());
                    ps.setLong(5, r.getEventsDuplicateDropped());
                    ps.setLong(6, r.getDirtyRecordCount());
                    ps.setDouble(7, r.getDedupHitRatePct());
                    ps.setString(8, r.getUpdatedAt());
                    ps.setLong(9, r.getUpdatedTsMs());
                },
                10
        );
    }
}
