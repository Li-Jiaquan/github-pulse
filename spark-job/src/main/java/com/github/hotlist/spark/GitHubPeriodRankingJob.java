package com.github.hotlist.spark;

import com.github.hotlist.spark.analytics.PeriodRankingCalculator;
import com.github.hotlist.spark.config.SparkJobConfig;
import com.github.hotlist.spark.model.DwdSchemas;
import com.github.hotlist.spark.model.PeriodRange;
import com.github.hotlist.spark.sink.MySqlPeriodWriter;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;

/**
 * Apache Spark 4.3.0 batch analytics job for computing Weekly, Monthly, and Yearly
 * GitHub leaderboards, period overviews, rising repos, language distributions, topic tags, and daily trends.
 */
public class GitHubPeriodRankingJob {

    private static final Logger LOG = LoggerFactory.getLogger(GitHubPeriodRankingJob.class);
    private static final DateTimeFormatter ISO_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneId.of("UTC"));

    public static void main(String[] args) throws Exception {
        SparkJobConfig config = SparkJobConfig.fromArgs(args);

        SparkSession.Builder builder = SparkSession.builder()
                .appName("GitHub-HotList-Spark-Period-Ranking")
                .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                .config("spark.sql.session.timeZone", config.getTimezone());

        if (!config.getMaster().isBlank()) {
            builder.master(config.getMaster());
        }

        try (SparkSession spark = builder.getOrCreate()) {
            String eventsPath = config.getInputDwdPath() + "/dwd_github_events";
            String reposPath = config.getInputDwdPath() + "/dwd_github_hot_repos";

            if (!pathExists(spark, eventsPath)) {
                LOG.warn("Input DWD events path does not exist yet: {}. Exiting cleanly.", eventsPath);
                return;
            }

            Dataset<Row> eventsDf = spark.read()
                    .schema(DwdSchemas.EVENTS_SCHEMA)
                    .option("basePath", eventsPath)
                    .option("recursiveFileLookup", "false")
                    .json(eventsPath)
                    .cache();

            Dataset<Row> reposDf = pathExists(spark, reposPath)
                    ? spark.read()
                            .schema(DwdSchemas.REPOS_SCHEMA)
                            .option("basePath", reposPath)
                            .json(reposPath)
                    : spark.createDataFrame(Collections.emptyList(), DwdSchemas.REPOS_SCHEMA);

            List<PeriodRange> periods = PeriodRange.resolvePeriods(config);
            String computedAt = ISO_UTC.format(Instant.now());
            boolean mysqlEnabled = !config.getMysqlUrl().isBlank();

            LOG.info("Running Spark period ranking: periods={} dualBot={} input={} output={} format={} mysqlEnabled={}",
                    periods, config.isDualBotMode(), config.getInputDwdPath(), config.getOutputAdsPath(),
                    config.getOutputFormat(), mysqlEnabled);

            for (PeriodRange period : periods) {
                LOG.info("Computing period: {}", period);
                Dataset<Row> latestMeta = PeriodRankingCalculator.prepareLatestRepoMetadata(reposDf, period).cache();

                Dataset<Row> rankingDf;
                Dataset<Row> languageDf;
                if (config.isDualBotMode()) {
                    Dataset<Row> rankingHuman = PeriodRankingCalculator.computePeriodRanking(
                            eventsDf, latestMeta, period, true, computedAt);
                    Dataset<Row> rankingAll = PeriodRankingCalculator.computePeriodRanking(
                            eventsDf, latestMeta, period, false, computedAt);
                    rankingDf = rankingHuman.unionByName(rankingAll).cache();

                    Dataset<Row> langHuman = PeriodRankingCalculator.computeLanguageStats(
                            eventsDf, latestMeta, period, true, computedAt);
                    Dataset<Row> langAll = PeriodRankingCalculator.computeLanguageStats(
                            eventsDf, latestMeta, period, false, computedAt);
                    languageDf = langHuman.unionByName(langAll).cache();
                } else {
                    rankingDf = PeriodRankingCalculator.computePeriodRanking(
                            eventsDf, latestMeta, period, config.isExcludeBots(), computedAt).cache();
                    languageDf = PeriodRankingCalculator.computeLanguageStats(
                            eventsDf, latestMeta, period, config.isExcludeBots(), computedAt).cache();
                }

                Dataset<Row> overviewDf = PeriodRankingCalculator.computePeriodOverview(
                        eventsDf, period, computedAt).cache();
                Dataset<Row> risingDf = PeriodRankingCalculator.computePeriodRisingRepos(
                        latestMeta, period, config.getRisingTopN(), computedAt).cache();
                Dataset<Row> topicDf = PeriodRankingCalculator.computePeriodTopicStats(
                        latestMeta, period, config.getTopicTopN(), computedAt).cache();
                Dataset<Row> trendDf = PeriodRankingCalculator.computeDailyTrend(
                        eventsDf, period, computedAt).cache();

                writeToHdfs(rankingDf, config.getOutputAdsPath() + "/ads_github_period_ranking", config.getOutputFormat());
                writeToHdfs(languageDf, config.getOutputAdsPath() + "/ads_github_period_language_stats", config.getOutputFormat());
                writeToHdfs(overviewDf, config.getOutputAdsPath() + "/ads_github_period_overview", config.getOutputFormat());
                writeToHdfs(risingDf, config.getOutputAdsPath() + "/ads_github_period_rising_repos", config.getOutputFormat());
                writeToHdfs(topicDf, config.getOutputAdsPath() + "/ads_github_period_topic_stats", config.getOutputFormat());
                writeToHdfs(trendDf, config.getOutputAdsPath() + "/ads_github_period_daily_trend", config.getOutputFormat());

                if (mysqlEnabled) {
                    MySqlPeriodWriter.writeAll(config, period, rankingDf, languageDf, overviewDf, risingDf, topicDf, trendDf);
                    LOG.info("Upserted period {} results into MySQL.", period.getPeriodKey());
                }

                latestMeta.unpersist();
                rankingDf.unpersist();
                languageDf.unpersist();
                overviewDf.unpersist();
                risingDf.unpersist();
                topicDf.unpersist();
                trendDf.unpersist();
            }

            eventsDf.unpersist();
        }
    }

    private static void writeToHdfs(Dataset<Row> df, String targetPath, String format) {
        var writer = df.coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .partitionBy("period_type", "period_key");

        if ("json".equalsIgnoreCase(format)) {
            writer.json(targetPath);
        } else {
            writer.parquet(targetPath);
        }
    }

    private static boolean pathExists(SparkSession spark, String uri) {
        try {
            Path p = new Path(uri);
            FileSystem fs = p.getFileSystem(spark.sparkContext().hadoopConfiguration());
            return fs.exists(p);
        } catch (Exception ex) {
            LOG.warn("Unable to check existence of path {}: {}", uri, ex.getMessage());
            return false;
        }
    }
}
