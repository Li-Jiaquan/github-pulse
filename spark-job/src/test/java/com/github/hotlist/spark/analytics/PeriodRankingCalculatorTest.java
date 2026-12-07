package com.github.hotlist.spark.analytics;

import com.github.hotlist.spark.model.DwdSchemas;
import com.github.hotlist.spark.model.PeriodRange;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PeriodRankingCalculatorTest {

    private static SparkSession spark;

    @BeforeAll
    static void setUpSpark() {
        spark = SparkSession.builder()
                .appName("PeriodRankingCalculatorTest")
                .master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();
    }

    @AfterAll
    static void tearDownSpark() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void testWeeklyMonthlyYearlyRankingLanguageAndTrend() {
        List<String> eventLines = List.of(
                // Week 2026-W50 (2026-12-07..2026-12-13)
                eventJson("e1", "WatchEvent", "org/alpha", "alice", false, 3.0, 0, "2026-12-07"),
                eventJson("e1", "WatchEvent", "org/alpha", "alice", false, 3.0, 0, "2026-12-07"), // duplicate event_id
                eventJson("e2", "ForkEvent", "org/alpha", "bob", false, 4.0, 0, "2026-12-07"),
                eventJson("e3", "PushEvent", "org/beta", "carol", false, 1.5, 4, "2026-12-07"),
                eventJson("e4", "WatchEvent", "org/bot-only", "dependabot[bot]", true, 3.0, 0, "2026-12-07"),
                // Earlier in same month 2026-12 (2026-12-02, outside W50)
                eventJson("e5", "WatchEvent", "org/beta", "dave", false, 3.0, 0, "2026-12-02"),
                eventJson("e6", "ReleaseEvent", "org/beta", "dave", false, 3.5, 0, "2026-12-02"),
                // Earlier in same year 2026 (2026-06-15, outside 2026-12)
                eventJson("e7", "ForkEvent", "org/gamma", "eve", false, 4.0, 0, "2026-06-15"),
                eventJson("e8", "ForkEvent", "org/gamma", "frank", false, 4.0, 0, "2026-06-15"),
                eventJson("e9", "WatchEvent", "org/gamma", "grace", false, 3.0, 0, "2026-06-15")
        );

        List<String> repoLines = List.of(
                repoJson("org/alpha", "Python", 1200, 150, 1796644800000L, "2026-12-07", "ai-agent,llm", 600.0),
                repoJson("org/beta", "Java", 800, 90, 1796644800000L, "2026-12-07", "llm,flink", 200.0),
                repoJson("org/gamma", "Rust", 2500, 300, 1796644800000L, "2026-12-07", "rust,llm", 850.0)
        );

        Dataset<Row> eventsDf = spark.read()
                .schema(DwdSchemas.EVENTS_SCHEMA)
                .json(spark.createDataset(eventLines, Encoders.STRING()));

        Dataset<Row> reposDf = spark.read()
                .schema(DwdSchemas.REPOS_SCHEMA)
                .json(spark.createDataset(repoLines, Encoders.STRING()));

        LocalDate anchor = LocalDate.of(2026, 12, 7);

        // 1. Weekly (W50): org/alpha (7.0) > org/beta (1.5); bot-only excluded
        PeriodRange week = PeriodRange.buildWeekPeriod(anchor, "iso", 10);
        Dataset<Row> weekMeta = PeriodRankingCalculator.prepareLatestRepoMetadata(reposDf, week);
        List<Row> weekRows = PeriodRankingCalculator
                .computePeriodRanking(eventsDf, weekMeta, week, true, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(2, weekRows.size());
        assertEquals("org/alpha", weekRows.get(0).getAs("repo_name"));
        assertEquals(7.0, ((Number) weekRows.get(0).getAs("total_heat_score")).doubleValue());
        assertEquals("Python", weekRows.get(0).getAs("language"));
        assertEquals(1200L, ((Number) weekRows.get(0).getAs("latest_stars")).longValue());
        assertEquals(2L, ((Number) weekRows.get(0).getAs("unique_actors")).longValue());

        // 2. Monthly (2026-12): org/beta (1.5 + 3.0 + 3.5 = 8.0) > org/alpha (7.0)
        PeriodRange month = PeriodRange.buildMonthPeriod(anchor, 10);
        Dataset<Row> monthMeta = PeriodRankingCalculator.prepareLatestRepoMetadata(reposDf, month);
        List<Row> monthRows = PeriodRankingCalculator
                .computePeriodRanking(eventsDf, monthMeta, month, true, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(2, monthRows.size());
        assertEquals("org/beta", monthRows.get(0).getAs("repo_name"));
        assertEquals(8.0, ((Number) monthRows.get(0).getAs("total_heat_score")).doubleValue());
        assertEquals(2L, ((Number) monthRows.get(0).getAs("active_days")).longValue());

        // 3. Yearly (2026): org/gamma (11.0) > org/beta (8.0) > org/alpha (7.0)
        PeriodRange year = PeriodRange.buildYearPeriod(anchor, 10);
        Dataset<Row> yearMeta = PeriodRankingCalculator.prepareLatestRepoMetadata(reposDf, year);
        List<Row> yearRows = PeriodRankingCalculator
                .computePeriodRanking(eventsDf, yearMeta, year, true, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(3, yearRows.size());
        assertEquals("org/gamma", yearRows.get(0).getAs("repo_name"));
        assertEquals("Rust", yearRows.get(0).getAs("language"));
        assertEquals(11.0, ((Number) yearRows.get(0).getAs("total_heat_score")).doubleValue());

        // 4. Language stats for Year 2026: shares sum to 100.0
        List<Row> langRows = PeriodRankingCalculator
                .computeLanguageStats(eventsDf, yearMeta, year, true, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(3, langRows.size());
        double totalShare = langRows.stream()
                .mapToDouble(r -> ((Number) r.getAs("heat_share_pct")).doubleValue())
                .sum();
        assertEquals(100.0, totalShare, 0.2);

        // 5. Daily trend for W50: includes 3 human + 1 bot = 4 events on 2026-12-07
        List<Row> trendRows = PeriodRankingCalculator
                .computeDailyTrend(eventsDf, week, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(1, trendRows.size());
        assertEquals("2026-12-07", trendRows.get(0).getAs("stat_date"));
        assertEquals(4L, ((Number) trendRows.get(0).getAs("total_events")).longValue());
        assertEquals(3L, ((Number) trendRows.get(0).getAs("human_events")).longValue());
        assertEquals(1L, ((Number) trendRows.get(0).getAs("bot_events")).longValue());

        // 6. Dual-bot check on W50 (include bots -> org/bot-only included)
        List<Row> weekAllBots = PeriodRankingCalculator
                .computePeriodRanking(eventsDf, weekMeta, week, false, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(3, weekAllBots.size());
        assertFalse((Boolean) weekAllBots.get(0).getAs("bot_filtered"));

        // 7. Period overview for Year 2026
        List<Row> overviewRows = PeriodRankingCalculator
                .computePeriodOverview(eventsDf, year, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(1, overviewRows.size());
        Row ov = overviewRows.get(0);
        assertEquals(9L, ((Number) ov.getAs("total_events")).longValue());
        assertEquals(8L, ((Number) ov.getAs("human_events")).longValue());
        assertEquals(1L, ((Number) ov.getAs("bot_events")).longValue());
        assertEquals(4L, ((Number) ov.getAs("star_events")).longValue());
        assertEquals(3L, ((Number) ov.getAs("fork_events")).longValue());

        // 8. Rising repos & Topic stats
        List<Row> risingRows = PeriodRankingCalculator
                .computePeriodRisingRepos(yearMeta, year, 10, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals(3, risingRows.size());
        assertEquals("org/gamma", risingRows.get(0).getAs("repo_name"));
        assertEquals(850.0, ((Number) risingRows.get(0).getAs("stars_per_day")).doubleValue());

        List<Row> topicRows = PeriodRankingCalculator
                .computePeriodTopicStats(yearMeta, year, 10, "2026-12-07T15:00:00Z")
                .collectAsList();
        assertEquals("llm", topicRows.get(0).getAs("topic"));
        assertEquals(3L, ((Number) topicRows.get(0).getAs("repo_count")).longValue());
    }

    private static String eventJson(
            String eventId,
            String eventType,
            String repoName,
            String actorLogin,
            boolean isBot,
            double heatWeight,
            int commitCount,
            String dt) {
        String[] parts = repoName.split("/");
        return String.format(
                "{\"event_id\":\"%s\",\"event_type\":\"%s\",\"repo_id\":100,\"repo_name\":\"%s\","
                        + "\"repo_owner\":\"%s\",\"repo_short_name\":\"%s\",\"repo_url\":\"https://github.com/%s\","
                        + "\"actor_login\":\"%s\",\"is_bot\":%s,\"heat_weight\":%.1f,\"commit_count\":%d,\"dt\":\"%s\"}",
                eventId, eventType, repoName, parts[0], parts[1], repoName, actorLogin, isBot, heatWeight, commitCount, dt);
    }

    private static String repoJson(
            String repoName,
            String language,
            long stars,
            long forks,
            long collectedTsMs,
            String dt,
            String topicsCsv,
            double starsPerDay) {
        return String.format(
                "{\"snapshot_id\":\"s1\",\"repo_id\":100,\"repo_name\":\"%s\",\"html_url\":\"https://github.com/%s\","
                        + "\"language\":\"%s\",\"description\":\"Desc\",\"topics_csv\":\"%s\",\"license_spdx\":\"MIT\","
                        + "\"stargazers_count\":%d,\"forks_count\":%d,\"fork_to_star_ratio\":0.1,\"repo_age_days\":3,"
                        + "\"stars_per_day\":%.1f,\"collected_ts_ms\":%d,\"dt\":\"%s\"}",
                repoName, repoName, language, topicsCsv, stars, forks, starsPerDay, collectedTsMs, dt);
    }
}
