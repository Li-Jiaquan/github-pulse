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

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies 100% numeric parity between DWS-backed period analytics and raw DWD period analytics
 * across Weekly, Monthly, and Yearly windows (including cross-day distinct actors and latency averages).
 */
class DwsDailyBuilderAndParityTest {

    private static SparkSession spark;

    @BeforeAll
    static void setUpSpark() {
        spark = SparkSession.builder()
                .appName("DwsDailyBuilderAndParityTest")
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
    void testDwsMatchesRawDwdAcrossWeekMonthAndYear() {
        List<String> eventLines = List.of(
                // Week 2026-W50
                eventJson("e1", "WatchEvent", "ENGAGEMENT", "org/alpha", "alice", false, 3.0, 0, 120L, "2026-12-07"),
                eventJson("e1", "WatchEvent", "ENGAGEMENT", "org/alpha", "alice", false, 3.0, 0, 120L, "2026-12-07"), // dup
                eventJson("e2", "ForkEvent", "ENGAGEMENT", "org/alpha", "bob", false, 4.0, 0, 180L, "2026-12-07"),
                eventJson("e3", "PushEvent", "CODE", "org/beta", "carol", false, 1.5, 4, 200L, "2026-12-07"),
                eventJson("e4", "WatchEvent", "ENGAGEMENT", "org/bot-only", "dependabot[bot]", true, 3.0, 0, 100L, "2026-12-07"),
                // Earlier in month 2026-12 (same actor alice on org/alpha to test cross-day distinct actor!)
                eventJson("e5", "WatchEvent", "ENGAGEMENT", "org/alpha", "alice", false, 3.0, 0, 140L, "2026-12-02"),
                eventJson("e6", "ReleaseEvent", "RELEASE", "org/beta", "dave", false, 3.5, 0, 160L, "2026-12-02"),
                // Earlier in year 2026
                eventJson("e7", "ForkEvent", "ENGAGEMENT", "org/gamma", "eve", false, 4.0, 0, 90L, "2026-06-15"),
                eventJson("e8", "ForkEvent", "ENGAGEMENT", "org/gamma", "frank", false, 4.0, 0, 110L, "2026-06-15"),
                eventJson("e9", "WatchEvent", "ENGAGEMENT", "org/gamma", "grace", false, 3.0, 0, 100L, "2026-06-15")
        );

        List<String> repoLines = List.of(
                repoJson("org/alpha", "Python", 1200, 150, 1796644800000L, "2026-12-07", "ai-agent,llm", 600.0),
                repoJson("org/beta", "Java", 800, 90, 1796644800000L, "2026-12-07", "llm,flink", 200.0),
                repoJson("org/gamma", "Rust", 2500, 300, 1781524800000L, "2026-06-15", "rust,llm", 850.0)
        );

        Dataset<Row> eventsDf = spark.read().schema(DwdSchemas.EVENTS_SCHEMA)
                .json(spark.createDataset(eventLines, Encoders.STRING()));
        Dataset<Row> reposDf = spark.read().schema(DwdSchemas.REPOS_SCHEMA)
                .json(spark.createDataset(repoLines, Encoders.STRING()));

        String computedAt = "2026-12-08T00:00:00Z";
        Dataset<Row> dwsRepo = DwsDailyBuilder.buildRepoDaily(eventsDf, computedAt).cache();
        Dataset<Row> dwsOverview = DwsDailyBuilder.buildOverviewDaily(eventsDf, computedAt).cache();
        Dataset<Row> dwsMeta = DwsDailyBuilder.buildRepoMetaDaily(reposDf).cache();
        Dataset<Row> dwsActor = DwsDailyBuilder.buildRepoActorDaily(eventsDf).cache();

        LocalDate anchor = LocalDate.of(2026, 12, 7);
        List<PeriodRange> periods = List.of(
                PeriodRange.buildWeekPeriod(anchor, "iso", 10),
                PeriodRange.buildMonthPeriod(anchor, 10),
                PeriodRange.buildYearPeriod(anchor, 10)
        );

        for (PeriodRange period : periods) {
            Dataset<Row> rawMeta = PeriodRankingCalculator.prepareLatestRepoMetadata(reposDf, period);
            Dataset<Row> dwsLatestMeta = PeriodRankingCalculator.prepareLatestRepoMetadataFromDws(dwsMeta, period);

            for (boolean excludeBots : new boolean[]{true, false}) {
                List<Row> rawRank = PeriodRankingCalculator
                        .computePeriodRanking(eventsDf, rawMeta, period, excludeBots, computedAt).collectAsList();
                List<Row> dwsRank = PeriodRankingCalculator
                        .computePeriodRankingFromDws(dwsRepo, dwsActor, dwsLatestMeta, period, excludeBots, computedAt).collectAsList();
                assertEquals(rawRank, dwsRank, "Ranking mismatch for " + period + " excludeBots=" + excludeBots);

                List<Row> rawLang = PeriodRankingCalculator
                        .computeLanguageStats(eventsDf, rawMeta, period, excludeBots, computedAt).collectAsList();
                List<Row> dwsLang = PeriodRankingCalculator
                        .computeLanguageStatsFromDws(dwsRepo, dwsLatestMeta, period, excludeBots, computedAt).collectAsList();
                assertEquals(rawLang, dwsLang, "Language stats mismatch for " + period + " excludeBots=" + excludeBots);
            }

            List<Row> rawOv = PeriodRankingCalculator.computePeriodOverview(eventsDf, period, computedAt).collectAsList();
            List<Row> dwsOv = PeriodRankingCalculator.computePeriodOverviewFromDws(dwsOverview, dwsRepo, dwsActor, period, computedAt).collectAsList();
            assertEquals(rawOv, dwsOv, "Overview mismatch for " + period);

            List<Row> rawTrend = PeriodRankingCalculator.computeDailyTrend(eventsDf, period, computedAt).collectAsList();
            List<Row> dwsTrend = PeriodRankingCalculator.computeDailyTrendFromDws(dwsOverview, period, computedAt).collectAsList();
            assertEquals(rawTrend, dwsTrend, "Daily trend mismatch for " + period);

            List<Row> rawRising = PeriodRankingCalculator.computePeriodRisingRepos(rawMeta, period, 10, computedAt).collectAsList();
            List<Row> dwsRising = PeriodRankingCalculator.computePeriodRisingRepos(dwsLatestMeta, period, 10, computedAt).collectAsList();
            assertEquals(rawRising, dwsRising, "Rising repos mismatch for " + period);

            List<Row> rawTopics = PeriodRankingCalculator.computePeriodTopicStats(rawMeta, period, 10, computedAt).collectAsList();
            List<Row> dwsTopics = PeriodRankingCalculator.computePeriodTopicStats(dwsLatestMeta, period, 10, computedAt).collectAsList();
            assertEquals(rawTopics, dwsTopics, "Topics mismatch for " + period);
        }

        dwsRepo.unpersist();
        dwsOverview.unpersist();
        dwsMeta.unpersist();
        dwsActor.unpersist();
    }

    private static String eventJson(
            String eventId, String eventType, String category, String repoName, String actor,
            boolean isBot, double heatWeight, int commits, long latencyMs, String dt) {
        String[] parts = repoName.split("/");
        return String.format(
                "{\"event_id\":\"%s\",\"event_type\":\"%s\",\"event_category\":\"%s\","
                        + "\"repo_id\":100,\"repo_name\":\"%s\",\"repo_owner\":\"%s\",\"repo_short_name\":\"%s\","
                        + "\"repo_url\":\"https://github.com/%s\",\"actor_login\":\"%s\",\"is_bot\":%s,"
                        + "\"commit_count\":%d,\"heat_weight\":%.2f,\"ingest_latency_ms\":%d,\"dt\":\"%s\",\"hr\":\"10\"}",
                eventId, eventType, category, repoName, parts[0], parts[1], repoName, actor, isBot, commits, heatWeight, latencyMs, dt);
    }

    private static String repoJson(
            String repoName, String language, long stars, long forks, long tsMs, String dt, String topics, double starsPerDay) {
        return String.format(
                "{\"repo_id\":100,\"repo_name\":\"%s\",\"html_url\":\"https://github.com/%s\","
                        + "\"language\":\"%s\",\"description\":\"desc\",\"topics_csv\":\"%s\",\"license_spdx\":\"MIT\","
                        + "\"stargazers_count\":%d,\"forks_count\":%d,\"fork_to_star_ratio\":0.12,\"repo_age_days\":10,"
                        + "\"stars_per_day\":%.1f,\"collected_ts_ms\":%d,\"dt\":\"%s\",\"hr\":\"10\"}",
                repoName, repoName, language, topics, stars, forks, starsPerDay, tsMs, dt);
    }
}
