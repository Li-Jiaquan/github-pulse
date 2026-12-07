package com.github.hotlist.spark.model;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Explicit Spark SQL schemas matching the cleaned DWD JSONL files written by `flink-job`.
 */
public final class DwdSchemas {

    private DwdSchemas() {}

    public static final StructType EVENTS_SCHEMA = new StructType()
            .add("event_id", DataTypes.StringType, true)
            .add("event_type", DataTypes.StringType, true)
            .add("event_category", DataTypes.StringType, true)
            .add("action", DataTypes.StringType, true)
            .add("repo_id", DataTypes.LongType, true)
            .add("repo_name", DataTypes.StringType, true)
            .add("repo_owner", DataTypes.StringType, true)
            .add("repo_short_name", DataTypes.StringType, true)
            .add("repo_url", DataTypes.StringType, true)
            .add("actor_id", DataTypes.LongType, true)
            .add("actor_login", DataTypes.StringType, true)
            .add("is_bot", DataTypes.BooleanType, true)
            .add("org_login", DataTypes.StringType, true)
            .add("is_public", DataTypes.BooleanType, true)
            .add("event_time", DataTypes.StringType, true)
            .add("event_ts_ms", DataTypes.LongType, true)
            .add("collected_at", DataTypes.StringType, true)
            .add("collected_ts_ms", DataTypes.LongType, true)
            .add("ingest_latency_ms", DataTypes.LongType, true)
            .add("commit_count", DataTypes.IntegerType, true)
            .add("ref", DataTypes.StringType, true)
            .add("branch_or_tag", DataTypes.StringType, true)
            .add("pr_number", DataTypes.IntegerType, true)
            .add("pr_merged", DataTypes.BooleanType, true)
            .add("issue_number", DataTypes.IntegerType, true)
            .add("forkee_full_name", DataTypes.StringType, true)
            .add("release_tag", DataTypes.StringType, true)
            .add("heat_weight", DataTypes.DoubleType, true)
            .add("cleaned_at", DataTypes.StringType, true)
            .add("dt", DataTypes.StringType, true)
            .add("hr", DataTypes.StringType, true);

    public static final StructType REPOS_SCHEMA = new StructType()
            .add("snapshot_id", DataTypes.StringType, true)
            .add("query_window", DataTypes.StringType, true)
            .add("rank", DataTypes.IntegerType, true)
            .add("repo_id", DataTypes.LongType, true)
            .add("repo_name", DataTypes.StringType, true)
            .add("repo_owner", DataTypes.StringType, true)
            .add("repo_short_name", DataTypes.StringType, true)
            .add("owner_login", DataTypes.StringType, true)
            .add("owner_type", DataTypes.StringType, true)
            .add("description", DataTypes.StringType, true)
            .add("html_url", DataTypes.StringType, true)
            .add("language", DataTypes.StringType, true)
            .add("topics_csv", DataTypes.StringType, true)
            .add("topic_count", DataTypes.IntegerType, true)
            .add("license_spdx", DataTypes.StringType, true)
            .add("stargazers_count", DataTypes.LongType, true)
            .add("forks_count", DataTypes.LongType, true)
            .add("open_issues_count", DataTypes.LongType, true)
            .add("watchers_count", DataTypes.LongType, true)
            .add("default_branch", DataTypes.StringType, true)
            .add("fork_to_star_ratio", DataTypes.DoubleType, true)
            .add("issue_to_star_ratio", DataTypes.DoubleType, true)
            .add("repo_age_days", DataTypes.LongType, true)
            .add("stars_per_day", DataTypes.DoubleType, true)
            .add("created_at", DataTypes.StringType, true)
            .add("updated_at", DataTypes.StringType, true)
            .add("pushed_at", DataTypes.StringType, true)
            .add("collected_at", DataTypes.StringType, true)
            .add("collected_ts_ms", DataTypes.LongType, true)
            .add("cleaned_at", DataTypes.StringType, true)
            .add("dt", DataTypes.StringType, true)
            .add("hr", DataTypes.StringType, true);
}
