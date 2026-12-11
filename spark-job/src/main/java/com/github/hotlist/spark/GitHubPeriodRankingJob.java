package com.github.hotlist.spark;

import com.github.hotlist.spark.analytics.DwsDailyBuilder;
import com.github.hotlist.spark.analytics.PeriodRankingCalculator;
import com.github.hotlist.spark.config.SparkJobConfig;
import com.github.hotlist.spark.lifecycle.HdfsLifecycleHelper;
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
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.apache.spark.sql.functions.col;

/**
 * Apache Spark 4.3.0 batch analytics job for computing Weekly, Monthly, and Yearly
 * GitHub leaderboards, period overviews, rising repos, language distributions, topic tags, and daily trends.
 * <p>
 * Supports DWS (Data Warehouse Summary) mode ({@code --use-dws true}, default): incrementally materializes
 * missing/recent daily partitions from DWD into compact DWS Parquet tables, then computes all period ADS
 * tables directly from DWS so yearly rollups stay fast even after DWD TTL purges old raw partitions.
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

        Path dwdRoot = new Path(config.getInputDwdPath());
        try (SparkSession spark = builder.getOrCreate();
             var warehouseLock = HdfsLifecycleHelper.lockWarehouse(
                     dwdRoot.getFileSystem(spark.sparkContext().hadoopConfiguration()), dwdRoot)) {
            FileSystem fs = dwdRoot.getFileSystem(spark.sparkContext().hadoopConfiguration());
            for (String table : List.of("dwd_github_events", "dwd_github_hot_repos")) {
                HdfsLifecycleHelper.recoverCompactionBackups(fs, dwdRoot, table, false);
            }
            List<PeriodRange> periods = PeriodRange.resolvePeriods(config);
            String computedAt = ISO_UTC.format(Instant.now());
            boolean mysqlEnabled = !config.getMysqlUrl().isBlank();

            LOG.info("Running Spark period ranking: periods={} useDws={} dualBot={} dwd={} dws={} ads={} format={} mysqlEnabled={}",
                    periods, config.isUseDws(), config.isDualBotMode(), config.getInputDwdPath(),
                    config.getDwsPath(), config.getOutputAdsPath(), config.getOutputFormat(), mysqlEnabled);

            if (config.isUseDws()) {
                runWithDws(spark, config, periods, computedAt, mysqlEnabled);
            } else {
                runDirectFromDwd(spark, config, periods, computedAt, mysqlEnabled);
            }
        }
    }

    private static void runWithDws(
            SparkSession spark,
            SparkJobConfig config,
            List<PeriodRange> periods,
            String computedAt,
            boolean mysqlEnabled) throws Exception {

        String dwdEventsRoot = config.getInputDwdPath() + "/dwd_github_events";
        String dwdReposRoot = config.getInputDwdPath() + "/dwd_github_hot_repos";
        String dwsRepoPath = config.getDwsPath() + "/dws_github_repo_daily";
        String dwsOverviewPath = config.getDwsPath() + "/dws_github_overview_daily";
        String dwsMetaPath = config.getDwsPath() + "/dws_github_repo_meta_daily";
        String dwsActorPath = config.getDwsPath() + "/dws_github_repo_actor_daily";

        LocalDate anchorDate = LocalDate.parse(config.getAnchorDate());
        LocalDate yesterday = anchorDate.minusDays(1);

        FileSystem dwdFs = new Path(config.getInputDwdPath()).getFileSystem(spark.sparkContext().hadoopConfiguration());
        FileSystem dwsFs = new Path(config.getDwsPath()).getFileSystem(spark.sparkContext().hadoopConfiguration());

        // 1. Incrementally refresh DWS event tables (missing dates + yesterday + today)
        TreeMap<LocalDate, Path> dwdEventDates = HdfsLifecycleHelper.listPartitionDates(dwdFs, new Path(dwdEventsRoot));
        TreeMap<LocalDate, Path> existingDwsDates = HdfsLifecycleHelper.listPartitionDates(dwsFs, new Path(dwsRepoPath));

        Set<LocalDate> eventDatesToRefresh = new TreeSet<>();
        for (LocalDate dt : dwdEventDates.keySet()) {
            if (!existingDwsDates.containsKey(dt) || dt.equals(anchorDate) || dt.equals(yesterday)) {
                eventDatesToRefresh.add(dt);
            }
        }

        if (!eventDatesToRefresh.isEmpty()) {
            List<String> pathsToRead = new ArrayList<>();
            for (LocalDate dt : eventDatesToRefresh) {
                pathsToRead.add(dwdEventDates.get(dt).toString());
            }
            LOG.info("Incrementally refreshing DWS event tables for {} date(s): {}", eventDatesToRefresh.size(), eventDatesToRefresh);
            Dataset<Row> incEventsDf = spark.read()
                    .schema(DwdSchemas.EVENTS_SCHEMA)
                    .option("basePath", dwdEventsRoot)
                    .json(pathsToRead.toArray(new String[0]))
                    .cache();

            writeDwsPartitioned(DwsDailyBuilder.buildRepoDaily(incEventsDf, computedAt), dwsRepoPath);
            writeDwsPartitioned(DwsDailyBuilder.buildOverviewDaily(incEventsDf, computedAt), dwsOverviewPath);
            writeDwsPartitioned(DwsDailyBuilder.buildRepoActorDaily(incEventsDf), dwsActorPath);
            incEventsDf.unpersist();
        }

        // 2. Incrementally refresh DWS repo metadata table
        TreeMap<LocalDate, Path> dwdRepoDates = HdfsLifecycleHelper.listPartitionDates(dwdFs, new Path(dwdReposRoot));
        TreeMap<LocalDate, Path> existingDwsMetaDates = HdfsLifecycleHelper.listPartitionDates(dwsFs, new Path(dwsMetaPath));

        Set<LocalDate> repoDatesToRefresh = new TreeSet<>();
        for (LocalDate dt : dwdRepoDates.keySet()) {
            if (!existingDwsMetaDates.containsKey(dt) || dt.equals(anchorDate) || dt.equals(yesterday)) {
                repoDatesToRefresh.add(dt);
            }
        }

        if (!repoDatesToRefresh.isEmpty()) {
            List<String> repoPathsToRead = new ArrayList<>();
            for (LocalDate dt : repoDatesToRefresh) {
                repoPathsToRead.add(dwdRepoDates.get(dt).toString());
            }
            LOG.info("Incrementally refreshing DWS repo metadata for {} date(s): {}", repoDatesToRefresh.size(), repoDatesToRefresh);
            Dataset<Row> incReposDf = spark.read()
                    .schema(DwdSchemas.REPOS_SCHEMA)
                    .option("basePath", dwdReposRoot)
                    .json(repoPathsToRead.toArray(new String[0]));

            writeDwsPartitioned(DwsDailyBuilder.buildRepoMetaDaily(incReposDf), dwsMetaPath);
        }

        if (!pathExists(spark, dwsRepoPath) || !pathExists(spark, dwsOverviewPath)) {
            LOG.warn("DWS tables not yet populated at {}. Exiting cleanly.", config.getDwsPath());
            return;
        }

        // 3. Read compact DWS Parquet tables and compute all 6 ADS period outputs
        Dataset<Row> dwsRepoDf = spark.read().parquet(dwsRepoPath).cache();
        Dataset<Row> dwsOverviewDf = spark.read().parquet(dwsOverviewPath).cache();
        Dataset<Row> dwsActorDf = pathExists(spark, dwsActorPath)
                ? spark.read().parquet(dwsActorPath).cache()
                : spark.emptyDataFrame();
        Dataset<Row> dwsMetaDf = pathExists(spark, dwsMetaPath)
                ? spark.read().parquet(dwsMetaPath).cache()
                : DwsDailyBuilder.buildRepoMetaDaily(
                        spark.createDataFrame(Collections.emptyList(), DwdSchemas.REPOS_SCHEMA));

        for (PeriodRange period : periods) {
            LOG.info("Computing period from DWS: {}", period);
            Dataset<Row> latestMeta = PeriodRankingCalculator.prepareLatestRepoMetadataFromDws(dwsMetaDf, period).cache();

            Dataset<Row> rankingDf;
            Dataset<Row> languageDf;
            if (config.isDualBotMode()) {
                Dataset<Row> rankingHuman = PeriodRankingCalculator.computePeriodRankingFromDws(
                        dwsRepoDf, dwsActorDf, latestMeta, period, true, computedAt);
                Dataset<Row> rankingAll = PeriodRankingCalculator.computePeriodRankingFromDws(
                        dwsRepoDf, dwsActorDf, latestMeta, period, false, computedAt);
                rankingDf = rankingHuman.unionByName(rankingAll).cache();

                Dataset<Row> langHuman = PeriodRankingCalculator.computeLanguageStatsFromDws(
                        dwsRepoDf, latestMeta, period, true, computedAt);
                Dataset<Row> langAll = PeriodRankingCalculator.computeLanguageStatsFromDws(
                        dwsRepoDf, latestMeta, period, false, computedAt);
                languageDf = langHuman.unionByName(langAll).cache();
            } else {
                rankingDf = PeriodRankingCalculator.computePeriodRankingFromDws(
                        dwsRepoDf, dwsActorDf, latestMeta, period, config.isExcludeBots(), computedAt).cache();
                languageDf = PeriodRankingCalculator.computeLanguageStatsFromDws(
                        dwsRepoDf, latestMeta, period, config.isExcludeBots(), computedAt).cache();
            }

            Dataset<Row> overviewDf = PeriodRankingCalculator.computePeriodOverviewFromDws(
                    dwsOverviewDf, dwsRepoDf, dwsActorDf, period, computedAt).cache();
            Dataset<Row> risingDf = PeriodRankingCalculator.computePeriodRisingRepos(
                    latestMeta, period, config.getRisingTopN(), computedAt).cache();
            Dataset<Row> topicDf = PeriodRankingCalculator.computePeriodTopicStats(
                    latestMeta, period, config.getTopicTopN(), computedAt).cache();
            Dataset<Row> trendDf = PeriodRankingCalculator.computeDailyTrendFromDws(
                    dwsOverviewDf, period, computedAt).cache();

            writeAllOutputs(config, period, rankingDf, languageDf, overviewDf, risingDf, topicDf, trendDf, mysqlEnabled);

            latestMeta.unpersist();
            rankingDf.unpersist();
            languageDf.unpersist();
            overviewDf.unpersist();
            risingDf.unpersist();
            topicDf.unpersist();
            trendDf.unpersist();
        }

        dwsRepoDf.unpersist();
        dwsOverviewDf.unpersist();
        if (pathExists(spark, dwsActorPath)) {
            dwsActorDf.unpersist();
        }
        if (pathExists(spark, dwsMetaPath)) {
            dwsMetaDf.unpersist();
        }
    }

    private static void runDirectFromDwd(
            SparkSession spark,
            SparkJobConfig config,
            List<PeriodRange> periods,
            String computedAt,
            boolean mysqlEnabled) throws Exception {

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

        for (PeriodRange period : periods) {
            LOG.info("Computing period directly from DWD: {}", period);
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

            writeAllOutputs(config, period, rankingDf, languageDf, overviewDf, risingDf, topicDf, trendDf, mysqlEnabled);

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

    private static void writeAllOutputs(
            SparkJobConfig config,
            PeriodRange period,
            Dataset<Row> rankingDf,
            Dataset<Row> languageDf,
            Dataset<Row> overviewDf,
            Dataset<Row> risingDf,
            Dataset<Row> topicDf,
            Dataset<Row> trendDf,
            boolean mysqlEnabled) throws Exception {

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
    }

    public static void writeDwsPartitioned(Dataset<Row> df, String targetPath) {
        df.repartition(col("dt"))
                .write()
                .mode(SaveMode.Overwrite)
                .partitionBy("dt")
                .parquet(targetPath);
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
