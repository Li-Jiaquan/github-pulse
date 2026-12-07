package com.github.hotlist.spark.sink;

import com.github.hotlist.spark.config.SparkJobConfig;
import com.github.hotlist.spark.model.PeriodRange;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Transactional JDBC writer that atomically replaces rows for each `(period_type, period_key)`
 * across all 6 period tables in MySQL 8.4.
 */
public final class MySqlPeriodWriter {

    private static final String DELETE_BY_PERIOD_FMT =
            "DELETE FROM %s WHERE period_type = ? AND period_key = ?";

    private static final String INSERT_RANKING_SQL = """
            INSERT INTO ads_github_period_ranking (
                period_type, period_key, bot_filtered, rank_no, period_start_date, period_end_date,
                repo_id, repo_name, repo_owner, repo_short_name, repo_url,
                language, description, topics_csv, license_spdx, latest_stars, latest_forks,
                total_heat_score, total_events, star_events, fork_events, pr_events,
                issue_events, push_events, release_events, total_commits,
                unique_actors, active_days, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_LANGUAGE_SQL = """
            INSERT INTO ads_github_period_language_stats (
                period_type, period_key, bot_filtered, rank_no, language, repo_count,
                total_events, star_events, fork_events, total_heat_score, heat_share_pct, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_OVERVIEW_SQL = """
            INSERT INTO ads_github_period_overview (
                period_type, period_key, period_start_date, period_end_date,
                total_events, human_events, bot_events, star_events, fork_events,
                engagement_events, code_events, collaboration_events, release_events, other_events,
                total_heat_score, active_repo_count, unique_actor_count, avg_ingest_latency_ms, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_RISING_SQL = """
            INSERT INTO ads_github_period_rising_repos (
                period_type, period_key, rank_no, repo_id, repo_name, repo_url,
                language, description, stargazers_count, forks_count, fork_to_star_ratio,
                repo_age_days, stars_per_day, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_TOPIC_SQL = """
            INSERT INTO ads_github_period_topic_stats (
                period_type, period_key, rank_no, topic, repo_count, total_stars, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    private static final String INSERT_TREND_SQL = """
            INSERT INTO ads_github_period_daily_trend (
                period_type, period_key, stat_date, total_events, human_events, bot_events,
                star_events, fork_events, pr_events, push_events,
                active_repo_count, unique_actor_count, total_heat_score, computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private MySqlPeriodWriter() {}

    public static void writeAll(
            SparkJobConfig config,
            PeriodRange period,
            Dataset<Row> rankingDf,
            Dataset<Row> languageDf,
            Dataset<Row> overviewDf,
            Dataset<Row> risingDf,
            Dataset<Row> topicDf,
            Dataset<Row> trendDf) throws Exception {

        Class.forName("com.mysql.cj.jdbc.Driver");
        List<Row> rankingRows = rankingDf.collectAsList();
        List<Row> languageRows = languageDf.collectAsList();
        List<Row> overviewRows = overviewDf.collectAsList();
        List<Row> risingRows = risingDf.collectAsList();
        List<Row> topicRows = topicDf.collectAsList();
        List<Row> trendRows = trendDf.collectAsList();

        try (Connection conn = DriverManager.getConnection(
                config.getMysqlUrl(), config.getMysqlUser(), config.getMysqlPassword())) {
            conn.setAutoCommit(false);
            try {
                replaceTable(conn, "ads_github_period_ranking", INSERT_RANKING_SQL, period, rankingRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setBoolean(3, Boolean.TRUE.equals(r.getAs("bot_filtered")));
                            ps.setInt(4, ((Number) r.getAs("rank_no")).intValue());
                            ps.setString(5, r.getAs("period_start_date"));
                            ps.setString(6, r.getAs("period_end_date"));
                            ps.setLong(7, ((Number) r.getAs("repo_id")).longValue());
                            ps.setString(8, r.getAs("repo_name"));
                            ps.setString(9, r.getAs("repo_owner"));
                            ps.setString(10, r.getAs("repo_short_name"));
                            ps.setString(11, r.getAs("repo_url"));
                            ps.setString(12, r.getAs("language"));
                            ps.setString(13, r.getAs("description"));
                            ps.setString(14, r.getAs("topics_csv"));
                            ps.setString(15, r.getAs("license_spdx"));
                            ps.setLong(16, ((Number) r.getAs("latest_stars")).longValue());
                            ps.setLong(17, ((Number) r.getAs("latest_forks")).longValue());
                            ps.setDouble(18, ((Number) r.getAs("total_heat_score")).doubleValue());
                            ps.setLong(19, ((Number) r.getAs("total_events")).longValue());
                            ps.setLong(20, ((Number) r.getAs("star_events")).longValue());
                            ps.setLong(21, ((Number) r.getAs("fork_events")).longValue());
                            ps.setLong(22, ((Number) r.getAs("pr_events")).longValue());
                            ps.setLong(23, ((Number) r.getAs("issue_events")).longValue());
                            ps.setLong(24, ((Number) r.getAs("push_events")).longValue());
                            ps.setLong(25, ((Number) r.getAs("release_events")).longValue());
                            ps.setLong(26, ((Number) r.getAs("total_commits")).longValue());
                            ps.setLong(27, ((Number) r.getAs("unique_actors")).longValue());
                            ps.setLong(28, ((Number) r.getAs("active_days")).longValue());
                            ps.setString(29, r.getAs("computed_at"));
                        });

                replaceTable(conn, "ads_github_period_language_stats", INSERT_LANGUAGE_SQL, period, languageRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setBoolean(3, Boolean.TRUE.equals(r.getAs("bot_filtered")));
                            ps.setInt(4, ((Number) r.getAs("rank_no")).intValue());
                            ps.setString(5, r.getAs("language"));
                            ps.setLong(6, ((Number) r.getAs("repo_count")).longValue());
                            ps.setLong(7, ((Number) r.getAs("total_events")).longValue());
                            ps.setLong(8, ((Number) r.getAs("star_events")).longValue());
                            ps.setLong(9, ((Number) r.getAs("fork_events")).longValue());
                            ps.setDouble(10, ((Number) r.getAs("total_heat_score")).doubleValue());
                            ps.setDouble(11, ((Number) r.getAs("heat_share_pct")).doubleValue());
                            ps.setString(12, r.getAs("computed_at"));
                        });

                replaceTable(conn, "ads_github_period_overview", INSERT_OVERVIEW_SQL, period, overviewRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setString(3, r.getAs("period_start_date"));
                            ps.setString(4, r.getAs("period_end_date"));
                            ps.setLong(5, ((Number) r.getAs("total_events")).longValue());
                            ps.setLong(6, ((Number) r.getAs("human_events")).longValue());
                            ps.setLong(7, ((Number) r.getAs("bot_events")).longValue());
                            ps.setLong(8, ((Number) r.getAs("star_events")).longValue());
                            ps.setLong(9, ((Number) r.getAs("fork_events")).longValue());
                            ps.setLong(10, ((Number) r.getAs("engagement_events")).longValue());
                            ps.setLong(11, ((Number) r.getAs("code_events")).longValue());
                            ps.setLong(12, ((Number) r.getAs("collaboration_events")).longValue());
                            ps.setLong(13, ((Number) r.getAs("release_events")).longValue());
                            ps.setLong(14, ((Number) r.getAs("other_events")).longValue());
                            ps.setDouble(15, ((Number) r.getAs("total_heat_score")).doubleValue());
                            ps.setLong(16, ((Number) r.getAs("active_repo_count")).longValue());
                            ps.setLong(17, ((Number) r.getAs("unique_actor_count")).longValue());
                            ps.setDouble(18, ((Number) r.getAs("avg_ingest_latency_ms")).doubleValue());
                            ps.setString(19, r.getAs("computed_at"));
                        });

                replaceTable(conn, "ads_github_period_rising_repos", INSERT_RISING_SQL, period, risingRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setInt(3, ((Number) r.getAs("rank_no")).intValue());
                            ps.setLong(4, ((Number) r.getAs("repo_id")).longValue());
                            ps.setString(5, r.getAs("repo_name"));
                            ps.setString(6, r.getAs("repo_url"));
                            ps.setString(7, r.getAs("language"));
                            ps.setString(8, r.getAs("description"));
                            ps.setLong(9, ((Number) r.getAs("stargazers_count")).longValue());
                            ps.setLong(10, ((Number) r.getAs("forks_count")).longValue());
                            ps.setDouble(11, ((Number) r.getAs("fork_to_star_ratio")).doubleValue());
                            ps.setLong(12, ((Number) r.getAs("repo_age_days")).longValue());
                            ps.setDouble(13, ((Number) r.getAs("stars_per_day")).doubleValue());
                            ps.setString(14, r.getAs("computed_at"));
                        });

                replaceTable(conn, "ads_github_period_topic_stats", INSERT_TOPIC_SQL, period, topicRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setInt(3, ((Number) r.getAs("rank_no")).intValue());
                            ps.setString(4, r.getAs("topic"));
                            ps.setLong(5, ((Number) r.getAs("repo_count")).longValue());
                            ps.setLong(6, ((Number) r.getAs("total_stars")).longValue());
                            ps.setString(7, r.getAs("computed_at"));
                        });

                replaceTable(conn, "ads_github_period_daily_trend", INSERT_TREND_SQL, period, trendRows,
                        (ps, r) -> {
                            ps.setString(1, r.getAs("period_type"));
                            ps.setString(2, r.getAs("period_key"));
                            ps.setString(3, r.getAs("stat_date"));
                            ps.setLong(4, ((Number) r.getAs("total_events")).longValue());
                            ps.setLong(5, ((Number) r.getAs("human_events")).longValue());
                            ps.setLong(6, ((Number) r.getAs("bot_events")).longValue());
                            ps.setLong(7, ((Number) r.getAs("star_events")).longValue());
                            ps.setLong(8, ((Number) r.getAs("fork_events")).longValue());
                            ps.setLong(9, ((Number) r.getAs("pr_events")).longValue());
                            ps.setLong(10, ((Number) r.getAs("push_events")).longValue());
                            ps.setLong(11, ((Number) r.getAs("active_repo_count")).longValue());
                            ps.setLong(12, ((Number) r.getAs("unique_actor_count")).longValue());
                            ps.setDouble(13, ((Number) r.getAs("total_heat_score")).doubleValue());
                            ps.setString(14, r.getAs("computed_at"));
                        });

                conn.commit();
            } catch (Exception ex) {
                conn.rollback();
                throw ex;
            }
        }
    }

    private static void replaceTable(
            Connection conn,
            String tableName,
            String insertSql,
            PeriodRange period,
            List<Row> rows,
            RowBinder binder) throws SQLException {

        String deleteSql = String.format(DELETE_BY_PERIOD_FMT, tableName);
        try (PreparedStatement delPs = conn.prepareStatement(deleteSql)) {
            delPs.setString(1, period.getPeriodType());
            delPs.setString(2, period.getPeriodKey());
            delPs.executeUpdate();
        }

        if (rows.isEmpty()) {
            return;
        }

        try (PreparedStatement insPs = conn.prepareStatement(insertSql)) {
            int batch = 0;
            for (Row row : rows) {
                binder.bind(insPs, row);
                insPs.addBatch();
                if (++batch >= 100) {
                    insPs.executeBatch();
                    batch = 0;
                }
            }
            if (batch > 0) {
                insPs.executeBatch();
            }
        }
    }

    @FunctionalInterface
    private interface RowBinder {
        void bind(PreparedStatement ps, Row row) throws SQLException;
    }
}
