package com.github.hotlist.spark.analytics;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;

import static org.apache.spark.sql.functions.*;

/**
 * Builds the 4 daily DWS (Data Warehouse Summary) Parquet tables from cleaned DWD streams:
 * <ul>
 *   <li>{@code dws_github_repo_daily}: per-(dt, bot_filtered, repo_name) daily activity metrics</li>
 *   <li>{@code dws_github_overview_daily}: per-dt platform overview &amp; daily trend metrics</li>
 *   <li>{@code dws_github_repo_meta_daily}: per-(dt, repo_name) latest repository metadata snapshot</li>
 *   <li>{@code dws_github_repo_actor_daily}: compact distinct (dt, bot_filtered, repo_name, actor_login) index
 *       for exact cross-day unique_actors / unique_actor_count rollups</li>
 * </ul>
 */
public final class DwsDailyBuilder {

    private DwsDailyBuilder() {}

    private static Dataset<Row> deduplicateEvents(Dataset<Row> eventsDf) {
        return eventsDf
                .filter(col("dt").isNotNull().and(length(trim(col("dt"))).gt(0)))
                .filter(col("event_id").isNotNull().and(col("repo_name").isNotNull()))
                .dropDuplicates("event_id");
    }

    public static Dataset<Row> buildRepoDaily(Dataset<Row> eventsDf, String computedAt) {
        Dataset<Row> deduped = deduplicateEvents(eventsDf);
        Dataset<Row> human = aggregateRepoDaily(
                deduped.filter(coalesce(col("is_bot"), lit(false)).equalTo(false)), true, computedAt);
        Dataset<Row> all = aggregateRepoDaily(deduped, false, computedAt);
        return human.unionByName(all);
    }

    private static Dataset<Row> aggregateRepoDaily(Dataset<Row> df, boolean botFiltered, String computedAt) {
        return df.groupBy(col("dt"), col("repo_name"))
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
                        countDistinct(col("actor_login")).as("unique_actors")
                )
                .withColumn("bot_filtered", lit(botFiltered))
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("dt"),
                        col("bot_filtered"),
                        col("repo_name"),
                        col("repo_id"),
                        col("repo_owner"),
                        col("repo_short_name"),
                        col("repo_url"),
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
                        col("computed_at")
                );
    }

    public static Dataset<Row> buildOverviewDaily(Dataset<Row> eventsDf, String computedAt) {
        Dataset<Row> deduped = deduplicateEvents(eventsDf);
        return deduped.groupBy(col("dt"))
                .agg(
                        count(lit(1)).as("total_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(false), 1L).otherwise(0L)).as("human_events"),
                        sum(when(coalesce(col("is_bot"), lit(false)).equalTo(true), 1L).otherwise(0L)).as("bot_events"),
                        sum(eventFlag("WatchEvent")).as("star_events"),
                        sum(eventFlag("ForkEvent")).as("fork_events"),
                        sum(eventFlag("PullRequestEvent")).as("pr_events"),
                        sum(eventFlag("PushEvent")).as("push_events"),
                        sum(categoryFlag("ENGAGEMENT")).as("engagement_events"),
                        sum(categoryFlag("CODE")).as("code_events"),
                        sum(categoryFlag("COLLABORATION")).as("collaboration_events"),
                        sum(categoryFlag("RELEASE")).as("release_events"),
                        sum(when(coalesce(col("event_category"), lit("OTHER"))
                                .isin("ENGAGEMENT", "CODE", "COLLABORATION", "RELEASE"), 0L).otherwise(1L)).as("other_events"),
                        round(sum(coalesce(col("heat_weight"), lit(1.0))), 2).as("total_heat_score"),
                        countDistinct(col("repo_name")).as("active_repo_count"),
                        countDistinct(col("actor_login")).as("unique_actor_count"),
                        coalesce(sum(col("ingest_latency_ms").cast(DataTypes.DoubleType)), lit(0.0)).as("total_ingest_latency_ms"),
                        count(col("ingest_latency_ms")).as("latency_sample_count")
                )
                .withColumn("computed_at", lit(computedAt))
                .select(
                        col("dt"),
                        col("total_events"),
                        col("human_events"),
                        col("bot_events"),
                        col("star_events"),
                        col("fork_events"),
                        col("pr_events"),
                        col("push_events"),
                        col("engagement_events"),
                        col("code_events"),
                        col("collaboration_events"),
                        col("release_events"),
                        col("other_events"),
                        col("total_heat_score"),
                        col("active_repo_count"),
                        col("unique_actor_count"),
                        col("total_ingest_latency_ms"),
                        col("latency_sample_count"),
                        col("computed_at")
                );
    }

    public static Dataset<Row> buildRepoMetaDaily(Dataset<Row> reposDf) {
        WindowSpec latestPerDay = Window.partitionBy(col("dt"), col("repo_name"))
                .orderBy(col("collected_ts_ms").desc_nulls_last());

        return reposDf
                .filter(col("dt").isNotNull().and(length(trim(col("dt"))).gt(0)))
                .filter(col("repo_name").isNotNull().and(length(trim(col("repo_name"))).gt(0)))
                .withColumn("_rn", row_number().over(latestPerDay))
                .filter(col("_rn").equalTo(1))
                .select(
                        col("dt"),
                        coalesce(col("repo_id"), lit(0L)).as("repo_id"),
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
                        coalesce(col("stars_per_day"), lit(0.0)).as("stars_per_day"),
                        coalesce(col("collected_ts_ms"), lit(0L)).as("collected_ts_ms")
                );
    }

    public static Dataset<Row> buildRepoActorDaily(Dataset<Row> eventsDf) {
        Dataset<Row> deduped = deduplicateEvents(eventsDf)
                .filter(col("actor_login").isNotNull().and(length(trim(col("actor_login"))).gt(0)));

        Dataset<Row> human = deduped
                .filter(coalesce(col("is_bot"), lit(false)).equalTo(false))
                .select(col("dt"), lit(true).as("bot_filtered"), col("repo_name"), col("actor_login"))
                .distinct();

        Dataset<Row> all = deduped
                .select(col("dt"), lit(false).as("bot_filtered"), col("repo_name"), col("actor_login"))
                .distinct();

        return human.unionByName(all);
    }

    private static Column eventFlag(String targetEventType) {
        return when(col("event_type").equalTo(targetEventType), 1L).otherwise(0L);
    }

    private static Column categoryFlag(String targetCategory) {
        return when(col("event_category").equalTo(targetCategory), 1L).otherwise(0L);
    }
}
