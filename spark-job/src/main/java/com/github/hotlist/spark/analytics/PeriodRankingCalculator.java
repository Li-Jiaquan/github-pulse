package com.github.hotlist.spark.analytics;

import com.github.hotlist.spark.model.PeriodRange;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;

import static org.apache.spark.sql.functions.*;

/**
 * Core Spark SQL analytics engine for computing Weekly, Monthly, and Yearly GitHub leaderboards,
 * period overviews, rising repos, language distributions, topic tags, and daily activity trends.
 */
public final class PeriodRankingCalculator {

    private PeriodRankingCalculator() {}

    public static Dataset<Row> prepareLatestRepoMetadata(Dataset<Row> reposDf, PeriodRange period) {
        Dataset<Row> inWindow = reposDf.filter(
                col("dt").geq(period.getStartDate()).and(col("dt").leq(period.getEndDate())));
        Dataset<Row> source = inWindow.isEmpty() ? reposDf : inWindow;

        WindowSpec latestSpec = Window.partitionBy("repo_name").orderBy(col("collected_ts_ms").desc_nulls_last());
        return source
                .filter(col("repo_name").isNotNull().and(length(trim(col("repo_name"))).gt(0)))
                .withColumn("_rn", row_number().over(latestSpec))
                .filter(col("_rn").equalTo(1))
                .select(
                        col("repo_id"),
                        col("repo_name"),
                        coalesce(col("html_url"), concat(lit("https://github.com/"), col("repo_name"))).as("html_url"),
                        coalesce(col("language"), lit("Unknown")).as("language"),
                        coalesce(col("description"), lit("")).as("description"),
                        coalesce(col("topics_csv"), lit("")).as("topics_csv"),
                        coalesce(col("license_spdx"), lit("None")).as("license_spdx"),
                        coalesce(col("stargazers_count"), lit(0L)).as("latest_stars"),
                        coalesce(col("forks_count"), lit(0L)).as("latest_forks"),
                        coalesce(col("fork_to_star_ratio"), lit(0.0)).as("fork_to_star_ratio"),
                        coalesce(col("repo_age_days"), lit(1L)).as("repo_age_days"),
                        coalesce(col("stars_per_day"), lit(0.0)).as("stars_per_day")
                );
    }

    private static Dataset<Row> filterAndDeduplicateEvents(
            Dataset<Row> eventsDf,
            PeriodRange period,
            boolean excludeBots) {
        Dataset<Row> filtered = eventsDf
                .filter(col("dt").geq(period.getStartDate()).and(col("dt").leq(period.getEndDate())))
                .filter(col("event_id").isNotNull().and(col("repo_name").isNotNull()))
                .dropDuplicates("event_id");

        if (excludeBots) {
            filtered = filtered.filter(coalesce(col("is_bot"), lit(false)).equalTo(false));
        }
        return filtered;
    }

    public static Dataset<Row> computePeriodRanking(
            Dataset<Row> eventsDf,
            Dataset<Row> latestRepoMetaDf,
            PeriodRange period,
            boolean excludeBots,
            String computedAt) {

        Dataset<Row> deduped = filterAndDeduplicateEvents(eventsDf, period, excludeBots);

        Dataset<Row> aggregated = deduped
                .groupBy("repo_name")
                .agg(
                        max(coalesce(col("repo_id"), lit(0L))).as("repo_id"),
                        first(coalesce(col("repo_owner"), lit("")), true).as("repo_owner"),
                        first(coalesce(col("repo_short_name"), lit("")), true).as("repo_short_name"),
                        first(coalesce(col("repo_url"), lit("")), true).as("repo_url"),
                        round(sum(coalesce(col("heat_weight"), lit(1.0))), 2).as("total_heat_score"),
                        count(lit(1)).as("total_events"),
                        sum(eventFlag("WatchEvent")).as("star_events"),
                        sum(eventFlag("ForkEvent")).as("fork_events"),
                        sum(eventFlag("PullRequestEvent")).as("pr_events"),
                        sum(eventFlag("IssuesEvent")).as("issue_events"),
                        sum(eventFlag("PushEvent")).as("push_events"),
                        sum(eventFlag("ReleaseEvent")).as("release_events"),
                        sum(coalesce(col("commit_count"), lit(0)).cast(DataTypes.LongType)).as("total_commits"),
                        countDistinct(col("actor_login")).as("unique_actors"),
                        countDistinct(col("dt")).as("active_days")
                );

        Dataset<Row> enriched = aggregated
                .join(latestRepoMetaDf, aggregated.col("repo_name").equalTo(latestRepoMetaDf.col("repo_name")), "left")
                .select(
                        aggregated.col("repo_name"),
                        aggregated.col("repo_id"),
                        aggregated.col("repo_owner"),
                        aggregated.col("repo_short_name"),
                        aggregated.col("repo_url"),
                        coalesce(latestRepoMetaDf.col("language"), lit("Unknown")).as("language"),
                        coalesce(latestRepoMetaDf.col("description"), lit("")).as("description"),
                        coalesce(latestRepoMetaDf.col("topics_csv"), lit("")).as("topics_csv"),
                        coalesce(latestRepoMetaDf.col("license_spdx"), lit("None")).as("license_spdx"),
                        coalesce(latestRepoMetaDf.col("latest_stars"), lit(0L)).as("latest_stars"),
                        coalesce(latestRepoMetaDf.col("latest_forks"), lit(0L)).as("latest_forks"),
                        aggregated.col("total_heat_score"),
                        aggregated.col("total_events"),
                        aggregated.col("star_events"),
                        aggregated.col("fork_events"),
                        aggregated.col("pr_events"),
                        aggregated.col("issue_events"),
                        aggregated.col("push_events"),
                        aggregated.col("release_events"),
                        aggregated.col("total_commits"),
                        aggregated.col("unique_actors"),
                        aggregated.col("active_days")
                );

        WindowSpec rankWindow = Window.orderBy(
                col("total_heat_score").desc(),
                col("star_events").desc(),
                col("total_events").desc(),
                col("repo_name").asc()
        );

        return enriched
                .withColumn("rank_no", row_number().over(rankWindow))
                .filter(col("rank_no").leq(period.getTopN()))
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("bot_filtered", lit(excludeBots))
                .withColumn("period_start_date", lit(period.getStartDate()))
                .withColumn("period_end_date", lit(period.getEndDate()))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("bot_filtered"),
                        col("rank_no"),
                        col("period_start_date"),
                        col("period_end_date"),
                        col("repo_id"),
                        col("repo_name"),
                        col("repo_owner"),
                        col("repo_short_name"),
                        col("repo_url"),
                        col("language"),
                        col("description"),
                        col("topics_csv"),
                        col("license_spdx"),
                        col("latest_stars"),
                        col("latest_forks"),
                        col("total_heat_score"),
                        col("total_events"),
                        col("star_events"),
                        col("fork_events"),
                        col("pr_events"),
                        col("issue_events"),
                        col("push_events"),
                        col("release_events"),
                        col("total_commits"),
                        col("unique_actors"),
                        col("active_days"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> computeLanguageStats(
            Dataset<Row> eventsDf,
            Dataset<Row> latestRepoMetaDf,
            PeriodRange period,
            boolean excludeBots,
            String computedAt) {

        Dataset<Row> deduped = filterAndDeduplicateEvents(eventsDf, period, excludeBots);

        Dataset<Row> withLang = deduped
                .join(latestRepoMetaDf, deduped.col("repo_name").equalTo(latestRepoMetaDf.col("repo_name")), "left")
                .select(
                        deduped.col("repo_name"),
                        deduped.col("event_type"),
                        deduped.col("heat_weight"),
                        coalesce(latestRepoMetaDf.col("language"), lit("Unknown")).as("language")
                );

        Dataset<Row> grouped = withLang
                .groupBy("language")
                .agg(
                        countDistinct(col("repo_name")).as("repo_count"),
                        count(lit(1)).as("total_events"),
                        sum(eventFlag("WatchEvent")).as("star_events"),
                        sum(eventFlag("ForkEvent")).as("fork_events"),
                        round(sum(coalesce(col("heat_weight"), lit(1.0))), 2).as("total_heat_score")
                );

        WindowSpec totalWindow = Window.orderBy(lit(1))
                .rowsBetween(Window.unboundedPreceding(), Window.unboundedFollowing());
        WindowSpec rankWindow = Window.orderBy(col("total_heat_score").desc(), col("total_events").desc(), col("language").asc());

        return grouped
                .withColumn("_grand_heat", sum(col("total_heat_score")).over(totalWindow))
                .withColumn(
                        "heat_share_pct",
                        when(col("_grand_heat").gt(0), round(col("total_heat_score").multiply(100.0).divide(col("_grand_heat")), 2))
                                .otherwise(lit(0.0))
                )
                .withColumn("rank_no", row_number().over(rankWindow))
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("bot_filtered", lit(excludeBots))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("bot_filtered"),
                        col("rank_no"),
                        col("language"),
                        col("repo_count"),
                        col("total_events"),
                        col("star_events"),
                        col("fork_events"),
                        col("total_heat_score"),
                        col("heat_share_pct"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> computePeriodOverview(
            Dataset<Row> eventsDf,
            PeriodRange period,
            String computedAt) {

        Dataset<Row> deduped = filterAndDeduplicateEvents(eventsDf, period, false);

        return deduped
                .agg(
                        count(lit(1)).as("total_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(false), 1L).otherwise(0L)).as("human_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(true), 1L).otherwise(0L)).as("bot_events"),
                        sum(eventFlag("WatchEvent")).as("star_events"),
                        sum(eventFlag("ForkEvent")).as("fork_events"),
                        sum(categoryFlag("ENGAGEMENT")).as("engagement_events"),
                        sum(categoryFlag("CODE")).as("code_events"),
                        sum(categoryFlag("COLLABORATION")).as("collaboration_events"),
                        sum(categoryFlag("RELEASE")).as("release_events"),
                        sum(when(coalesce(col("event_category"), lit("OTHER"))
                                .isin("ENGAGEMENT", "CODE", "COLLABORATION", "RELEASE"), 0L).otherwise(1L)).as("other_events"),
                        round(sum(coalesce(col("heat_weight"), lit(1.0))), 2).as("total_heat_score"),
                        countDistinct(col("repo_name")).as("active_repo_count"),
                        countDistinct(col("actor_login")).as("unique_actor_count"),
                        round(coalesce(avg(col("ingest_latency_ms")), lit(0.0)), 2).as("avg_ingest_latency_ms")
                )
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("period_start_date", lit(period.getStartDate()))
                .withColumn("period_end_date", lit(period.getEndDate()))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("period_start_date"),
                        col("period_end_date"),
                        col("total_events"),
                        col("human_events"),
                        col("bot_events"),
                        col("star_events"),
                        col("fork_events"),
                        col("engagement_events"),
                        col("code_events"),
                        col("collaboration_events"),
                        col("release_events"),
                        col("other_events"),
                        col("total_heat_score"),
                        col("active_repo_count"),
                        col("unique_actor_count"),
                        col("avg_ingest_latency_ms"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> computePeriodRisingRepos(
            Dataset<Row> latestRepoMetaDf,
            PeriodRange period,
            int topN,
            String computedAt) {

        WindowSpec rankWindow = Window.orderBy(
                col("stars_per_day").desc(),
                col("latest_stars").desc(),
                col("repo_name").asc()
        );

        return latestRepoMetaDf
                .withColumn("rank_no", row_number().over(rankWindow))
                .filter(col("rank_no").leq(topN))
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("rank_no"),
                        coalesce(col("repo_id"), lit(0L)).as("repo_id"),
                        col("repo_name"),
                        col("html_url").as("repo_url"),
                        col("language"),
                        col("description"),
                        col("latest_stars").as("stargazers_count"),
                        col("latest_forks").as("forks_count"),
                        col("fork_to_star_ratio"),
                        col("repo_age_days"),
                        col("stars_per_day"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> computePeriodTopicStats(
            Dataset<Row> latestRepoMetaDf,
            PeriodRange period,
            int topN,
            String computedAt) {

        Dataset<Row> exploded = latestRepoMetaDf
                .filter(length(trim(col("topics_csv"))).gt(0))
                .withColumn("topic", explode(split(col("topics_csv"), ",")))
                .withColumn("topic", trim(lower(col("topic"))))
                .filter(length(col("topic")).gt(0));

        Dataset<Row> grouped = exploded
                .groupBy("topic")
                .agg(
                        countDistinct(col("repo_name")).as("repo_count"),
                        sum(coalesce(col("latest_stars"), lit(0L))).as("total_stars")
                );

        WindowSpec rankWindow = Window.orderBy(
                col("repo_count").desc(),
                col("total_stars").desc(),
                col("topic").asc()
        );

        return grouped
                .withColumn("rank_no", row_number().over(rankWindow))
                .filter(col("rank_no").leq(topN))
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("rank_no"),
                        col("topic"),
                        col("repo_count"),
                        col("total_stars"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> computeDailyTrend(
            Dataset<Row> eventsDf,
            PeriodRange period,
            String computedAt) {

        Dataset<Row> deduped = filterAndDeduplicateEvents(eventsDf, period, false);

        return deduped
                .groupBy(col("dt").as("stat_date"))
                .agg(
                        count(lit(1)).as("total_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(false), 1L).otherwise(0L)).as("human_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(true), 1L).otherwise(0L)).as("bot_events"),
                        sum(eventFlag("WatchEvent")).as("star_events"),
                        sum(eventFlag("ForkEvent")).as("fork_events"),
                        sum(eventFlag("PullRequestEvent")).as("pr_events"),
                        sum(eventFlag("PushEvent")).as("push_events"),
                        countDistinct(col("repo_name")).as("active_repo_count"),
                        countDistinct(col("actor_login")).as("unique_actor_count"),
                        round(sum(coalesce(col("heat_weight"), lit(1.0))), 2).as("total_heat_score")
                )
                .withColumn("period_type", lit(period.getPeriodType()))
                .withColumn("period_key", lit(period.getPeriodKey()))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("period_type"),
                        col("period_key"),
                        col("stat_date"),
                        col("total_events"),
                        col("human_events"),
                        col("bot_events"),
                        col("star_events"),
                        col("fork_events"),
                        col("pr_events"),
                        col("push_events"),
                        col("active_repo_count"),
                        col("unique_actor_count"),
                        col("total_heat_score"),
                        col("computed_at")
                )
                .orderBy(col("stat_date").asc());
    }

    private static Column eventFlag(String targetEventType) {
        return when(col("event_type").equalTo(targetEventType), 1L).otherwise(0L);
    }

    private static Column categoryFlag(String targetCategory) {
        return when(col("event_category").equalTo(targetCategory), 1L).otherwise(0L);
    }
}
