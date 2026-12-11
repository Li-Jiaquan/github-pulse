package com.github.hotlist.spark;

import com.github.hotlist.spark.analytics.DwsDailyBuilder;
import com.github.hotlist.spark.config.MaintenanceConfig;
import com.github.hotlist.spark.lifecycle.HdfsLifecycleHelper;
import com.github.hotlist.spark.model.DwdSchemas;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Daily HDFS Data Warehouse Lifecycle Maintenance Job:
 * <ol>
 *   <li>Clean orphan Flink {@code .inprogress.} files in past partitions ({@code dt < anchorDate})</li>
 *   <li>Materialize missing / yesterday DWS daily Parquet partitions</li>
 *   <li>Losslessly compact past DWD JSONL small files into 1 GZIP-compressed file per day</li>
 *   <li>Enforce layered TTL expiration across DWD (35d), dirty (14d), daily ADS (90d), and DWS (1095d)</li>
 *   <li>Clean stale Flink checkpoint directories for non-active JobIDs</li>
 * </ol>
 */
public class GitHubHdfsMaintenanceJob {

    private static final Logger LOG = LoggerFactory.getLogger(GitHubHdfsMaintenanceJob.class);
    private static final DateTimeFormatter ISO_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneId.of("UTC"));

    public static void main(String[] args) throws Exception {
        MaintenanceConfig config = MaintenanceConfig.fromArgs(args);
        LocalDate anchorDate = config.getAnchorLocalDate();
        long nowMs = System.currentTimeMillis();
        String computedAt = ISO_UTC.format(Instant.now());

        LOG.info("Starting GitHubHdfsMaintenanceJob anchorDate={} dryRun={} dwd={} dws={} dwdTTL={}d dirtyTTL={}d dwsTTL={}d",
                anchorDate, config.isDryRun(), config.getDwdPath(), config.getDwsPath(),
                config.getDwdRetentionDays(), config.getDirtyRetentionDays(), config.getDwsRetentionDays());

        SparkSession.Builder builder = SparkSession.builder()
                .appName("GitHub-HotList-HDFS-Lifecycle-Maintenance")
                .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                .config("spark.sql.session.timeZone", config.getTimezone());

        if (!config.getMaster().isBlank()) {
            builder.master(config.getMaster());
        }

        Path dwdRoot = new Path(config.getDwdPath());
        try (SparkSession spark = builder.getOrCreate();
             var warehouseLock = config.isDryRun() ? null : HdfsLifecycleHelper.lockWarehouse(
                     dwdRoot.getFileSystem(spark.sparkContext().hadoopConfiguration()), dwdRoot)) {
            FileSystem dwdFs = dwdRoot.getFileSystem(spark.sparkContext().hadoopConfiguration());
            FileSystem dwsFs = new Path(config.getDwsPath()).getFileSystem(spark.sparkContext().hadoopConfiguration());

            for (String table : List.of("dwd_github_events", "dwd_github_hot_repos")) {
                HdfsLifecycleHelper.recoverCompactionBackups(dwdFs, dwdRoot, table, config.isDryRun());
            }

            int orphanRemoved = config.getOrphanInprogressHours() > 0
                    ? cleanOrphanInprogress(dwdFs, dwdRoot, null, anchorDate, nowMs, config) : 0;

            // Step B: DWS Daily Materialization (past days missing from DWS + yesterday)
            int dwsDaysBuilt = 0;
            if (config.isBuildDws()) {
                dwsDaysBuilt = materializePastDws(spark, dwdFs, dwsFs, config, anchorDate, computedAt);
            }

            // Step C: Lossless DWD Small-File Compaction (past days dt < anchorDate -> 1 .gz file/day)
            int compactedPartitions = 0;
            if (config.isCompactDwd()) {
                compactedPartitions += compactDwdTable(spark, dwdFs, config, "dwd_github_events", anchorDate);
                compactedPartitions += compactDwdTable(spark, dwdFs, config, "dwd_github_hot_repos", anchorDate);
            }

            // Step D: Layered TTL Purge
            int expiredDeleted = 0;
            expiredDeleted += purgeExpiredPartitions(dwdFs, new Path(config.getDwdPath(), "dwd_github_events"),
                    anchorDate, config.getDwdRetentionDays(), config.isDryRun());
            expiredDeleted += purgeExpiredPartitions(dwdFs, new Path(config.getDwdPath(), "dwd_github_hot_repos"),
                    anchorDate, config.getDwdRetentionDays(), config.isDryRun());
            expiredDeleted += purgeExpiredPartitions(dwdFs, new Path(config.getDwdPath(), "dwd_github_dirty_records"),
                    anchorDate, config.getDirtyRetentionDays(), config.isDryRun());

            // Daily ADS tables written by Flink under dwdPath (ads_github_*)
            if (dwdFs.exists(new Path(config.getDwdPath()))) {
                for (FileStatus st : dwdFs.listStatus(new Path(config.getDwdPath()))) {
                    if (st.isDirectory() && st.getPath().getName().startsWith("ads_github_")) {
                        expiredDeleted += purgeExpiredPartitions(
                                dwdFs, st.getPath(), anchorDate, config.getAdsDailyRetentionDays(), config.isDryRun());
                    }
                }
            }

            // DWS tables TTL (default 1095d; 0 = forever)
            for (String dwsTable : List.of(
                    "dws_github_repo_daily",
                    "dws_github_overview_daily",
                    "dws_github_repo_meta_daily",
                    "dws_github_repo_actor_daily")) {
                expiredDeleted += purgeExpiredPartitions(dwsFs, new Path(config.getDwsPath(), dwsTable),
                        anchorDate, config.getDwsRetentionDays(), config.isDryRun());
            }

            // Step E: Stale Flink Checkpoint Cleanup
            int checkpointsDeleted = cleanStaleCheckpoints(spark, config, nowMs);

            LOG.info("HDFS Maintenance Summary: orphanInprogressRemoved={} dwsDaysBuilt={} dwdPartitionsCompacted={} expiredPartitionsDeleted={} staleCheckpointsDeleted={} dryRun={}",
                    orphanRemoved, dwsDaysBuilt, compactedPartitions, expiredDeleted, checkpointsDeleted, config.isDryRun());
        }
    }

    private static int cleanOrphanInprogress(
            FileSystem fs,
            Path dir,
            LocalDate currentPartDate,
            LocalDate anchorDate,
            long nowMs,
            MaintenanceConfig config) throws IOException {
        if (!fs.exists(dir)) {
            return 0;
        }
        int deleted = 0;
        for (FileStatus st : fs.listStatus(dir)) {
            String name = st.getPath().getName();
            if (st.isDirectory()) {
                if ("_compaction_tmp".equals(name)) {
                    continue;
                }
                LocalDate nextPartDate = HdfsLifecycleHelper.parsePartitionDate(name).orElse(currentPartDate);
                deleted += cleanOrphanInprogress(fs, st.getPath(), nextPartDate, anchorDate, nowMs, config);
            } else if (HdfsLifecycleHelper.isOrphanInprogress(
                    name, currentPartDate, anchorDate, st.getModificationTime(), nowMs, config.getOrphanInprogressHours())) {
                if (config.isDryRun()) {
                    LOG.info("[DRY-RUN] Would delete orphan .inprogress file: {}", st.getPath());
                } else {
                    if (fs.delete(st.getPath(), false)) {
                        LOG.info("Deleted orphan .inprogress file: {}", st.getPath());
                    }
                }
                deleted++;
            }
        }
        return deleted;
    }

    private static int materializePastDws(
            SparkSession spark,
            FileSystem dwdFs,
            FileSystem dwsFs,
            MaintenanceConfig config,
            LocalDate anchorDate,
            String computedAt) throws IOException {

        String dwdEventsRoot = config.getDwdPath() + "/dwd_github_events";
        String dwdReposRoot = config.getDwdPath() + "/dwd_github_hot_repos";
        String dwsRepoPath = config.getDwsPath() + "/dws_github_repo_daily";
        String dwsOverviewPath = config.getDwsPath() + "/dws_github_overview_daily";
        String dwsMetaPath = config.getDwsPath() + "/dws_github_repo_meta_daily";
        String dwsActorPath = config.getDwsPath() + "/dws_github_repo_actor_daily";

        LocalDate yesterday = anchorDate.minusDays(1);
        TreeMap<LocalDate, Path> dwdEventDates = HdfsLifecycleHelper.listPartitionDates(dwdFs, new Path(dwdEventsRoot));
        TreeMap<LocalDate, Path> existingDwsDates = HdfsLifecycleHelper.listPartitionDates(dwsFs, new Path(dwsRepoPath));

        Set<LocalDate> targetEventDates = new TreeSet<>();
        for (LocalDate dt : dwdEventDates.keySet()) {
            if (dt.isBefore(anchorDate) && (!existingDwsDates.containsKey(dt) || dt.equals(yesterday))) {
                targetEventDates.add(dt);
            }
        }

        if (!targetEventDates.isEmpty()) {
            if (config.isDryRun()) {
                LOG.info("[DRY-RUN] Would materialize DWS event partitions for dates: {}", targetEventDates);
            } else {
                List<String> paths = new ArrayList<>();
                for (LocalDate dt : targetEventDates) {
                    paths.add(dwdEventDates.get(dt).toString());
                }
                LOG.info("Materializing DWS event tables for past dates: {}", targetEventDates);
                Dataset<Row> eventsDf = spark.read()
                        .schema(DwdSchemas.EVENTS_SCHEMA)
                        .option("basePath", dwdEventsRoot)
                        .json(paths.toArray(new String[0]))
                        .cache();

                GitHubPeriodRankingJob.writeDwsPartitioned(DwsDailyBuilder.buildRepoDaily(eventsDf, computedAt), dwsRepoPath);
                GitHubPeriodRankingJob.writeDwsPartitioned(DwsDailyBuilder.buildOverviewDaily(eventsDf, computedAt), dwsOverviewPath);
                GitHubPeriodRankingJob.writeDwsPartitioned(DwsDailyBuilder.buildRepoActorDaily(eventsDf), dwsActorPath);
                eventsDf.unpersist();
            }
        }

        TreeMap<LocalDate, Path> dwdRepoDates = HdfsLifecycleHelper.listPartitionDates(dwdFs, new Path(dwdReposRoot));
        TreeMap<LocalDate, Path> existingMetaDates = HdfsLifecycleHelper.listPartitionDates(dwsFs, new Path(dwsMetaPath));
        Set<LocalDate> targetRepoDates = new TreeSet<>();
        for (LocalDate dt : dwdRepoDates.keySet()) {
            if (dt.isBefore(anchorDate) && (!existingMetaDates.containsKey(dt) || dt.equals(yesterday))) {
                targetRepoDates.add(dt);
            }
        }

        if (!targetRepoDates.isEmpty()) {
            if (config.isDryRun()) {
                LOG.info("[DRY-RUN] Would materialize DWS repo metadata for dates: {}", targetRepoDates);
            } else {
                List<String> paths = new ArrayList<>();
                for (LocalDate dt : targetRepoDates) {
                    paths.add(dwdRepoDates.get(dt).toString());
                }
                LOG.info("Materializing DWS repo metadata for past dates: {}", targetRepoDates);
                Dataset<Row> reposDf = spark.read()
                        .schema(DwdSchemas.REPOS_SCHEMA)
                        .option("basePath", dwdReposRoot)
                        .json(paths.toArray(new String[0]));

                GitHubPeriodRankingJob.writeDwsPartitioned(DwsDailyBuilder.buildRepoMetaDaily(reposDf), dwsMetaPath);
            }
        }

        return targetEventDates.size();
    }

    private static int compactDwdTable(
            SparkSession spark,
            FileSystem fs,
            MaintenanceConfig config,
            String tableName,
            LocalDate anchorDate) throws IOException {

        Path tableDir = new Path(config.getDwdPath(), tableName);
        TreeMap<LocalDate, Path> partitions = HdfsLifecycleHelper.listPartitionDates(fs, tableDir);
        int compacted = 0;

        for (Map.Entry<LocalDate, Path> entry : partitions.entrySet()) {
            LocalDate dt = entry.getKey();
            if (!dt.isBefore(anchorDate)) {
                continue;
            }
            Path partPath = entry.getValue();
            Map<String, CompactionFile> inventory = compactionInventory(fs, partPath);
            if (inventory.keySet().stream().anyMatch(name -> name.contains(".inprogress."))) {
                LOG.warn("Skipping compaction of {} with uncommitted Flink files", partPath);
                continue;
            }
            List<Path> dataFiles = inventory.entrySet().stream()
                    .filter(file -> file.getValue().length() > 0 && isDataFile(new Path(file.getKey())))
                    .map(file -> new Path(partPath, file.getKey()))
                    .toList();
            if (dataFiles.isEmpty()) {
                continue;
            }
            if (dataFiles.size() == 1 && dataFiles.get(0).getName().endsWith(".gz")) {
                LOG.info("Skipping already-compacted partition {}/dt={}", tableName, dt);
                continue;
            }

            if (config.isDryRun()) {
                LOG.info("[DRY-RUN] Would compact {}/dt={} ({} files -> 1 .gz file)", tableName, dt, dataFiles.size());
                compacted++;
                continue;
            }

            String[] inputPaths = dataFiles.stream().map(Path::toString).toArray(String[]::new);
            Path tmpRoot = new Path(config.getDwdPath() + "/_compaction_tmp/" + tableName);
            Path tmpPartDir = new Path(tmpRoot, "dt=" + dt);
            Path tmpHrDir = new Path(tmpPartDir, "hr=00");
            Path backupDir = new Path(tmpRoot, "dt=" + dt + ".bak");

            if (fs.exists(tmpPartDir)) {
                fs.delete(tmpPartDir, true);
            }
            if (fs.exists(backupDir)) {
                throw new IOException("Preserving previous compaction backup " + backupDir);
            }

            Dataset<String> rawLines = spark.read().textFile(inputPaths).cache();
            long srcCount = rawLines.count();
            rawLines.coalesce(1)
                    .write()
                    .mode(SaveMode.Overwrite)
                    .option("compression", "gzip")
                    .text(tmpHrDir.toString());
            rawLines.unpersist();

            long dstCount = spark.read().textFile(tmpHrDir.toString()).count();
            if (dstCount != srcCount) {
                fs.delete(tmpPartDir, true);
                throw new IllegalStateException(
                        "Compaction row count mismatch for " + tableName + "/dt=" + dt
                                + ": src=" + srcCount + " dst=" + dstCount);
            }

            HdfsLifecycleHelper.renameWithoutOverwrite(fs, partPath, backupDir);
            try {
                HdfsLifecycleHelper.renameWithoutOverwrite(fs, tmpPartDir, partPath);
            } catch (IOException failure) {
                try {
                    HdfsLifecycleHelper.renameWithoutOverwrite(fs, backupDir, partPath);
                } catch (IOException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
            if (!inventory.equals(compactionInventory(fs, backupDir))) {
                throw new IOException("Source files changed during compaction; preserving backup " + backupDir);
            }
            if (!fs.delete(backupDir, true)) {
                throw new IOException("Could not remove the verified compaction backup " + backupDir);
            }
            LOG.info("Compacted {}/dt={}: {} files -> 1 gzip file ({} lines verified)",
                    tableName, dt, dataFiles.size(), dstCount);
            compacted++;
        }

        return compacted;
    }

    private record CompactionFile(long length, long modifiedAt) {}

    private static Map<String, CompactionFile> compactionInventory(FileSystem fs, Path root) throws IOException {
        String rootPath = fs.makeQualified(root).toUri().getPath();
        int prefixLength = rootPath.endsWith("/") ? rootPath.length() : rootPath.length() + 1;
        Map<String, CompactionFile> result = new TreeMap<>();
        var files = fs.listFiles(root, true);
        while (files.hasNext()) {
            FileStatus file = files.next();
            String relative = file.getPath().toUri().getPath().substring(prefixLength);
            result.put(relative, new CompactionFile(file.getLen(), file.getModificationTime()));
        }
        return result;
    }

    private static boolean isDataFile(Path path) {
        String name = path.getName();
        return !name.startsWith(".") && !name.startsWith("_");
    }

    private static int purgeExpiredPartitions(
            FileSystem fs,
            Path tableDir,
            LocalDate anchorDate,
            int retentionDays,
            boolean dryRun) throws IOException {
        if (retentionDays <= 0 || !fs.exists(tableDir)) {
            return 0;
        }
        int deleted = 0;
        for (Map.Entry<LocalDate, Path> entry : HdfsLifecycleHelper.listPartitionDates(fs, tableDir).entrySet()) {
            if (HdfsLifecycleHelper.isExpired(entry.getKey(), anchorDate, retentionDays)) {
                if (dryRun) {
                    LOG.info("[DRY-RUN] Would purge expired partition (TTL={}d): {}", retentionDays, entry.getValue());
                } else {
                    fs.delete(entry.getValue(), true);
                    LOG.info("Purged expired partition (TTL={}d): {}", retentionDays, entry.getValue());
                }
                deleted++;
            }
        }
        return deleted;
    }

    private static int cleanStaleCheckpoints(SparkSession spark, MaintenanceConfig config, long nowMs) throws IOException {
        if (config.getCheckpointDir().isBlank() || config.getCheckpointRetentionDays() <= 0) {
            return 0;
        }
        Optional<Set<String>> activeJobsOpt = HdfsLifecycleHelper.fetchActiveFlinkJobIds(config.getFlinkRestUrl());
        if (activeJobsOpt.isEmpty()) {
            LOG.info("Flink REST URL not configured or unreachable; skipping stale checkpoint cleanup.");
            return 0;
        }
        Set<String> activeJobs = activeJobsOpt.get();
        Path cpRoot = new Path(config.getCheckpointDir());
        FileSystem fs = cpRoot.getFileSystem(spark.sparkContext().hadoopConfiguration());
        if (!fs.exists(cpRoot)) {
            return 0;
        }
        long thresholdMs = config.getCheckpointRetentionDays() * 86_400_000L;
        int deleted = 0;
        for (FileStatus st : fs.listStatus(cpRoot)) {
            if (!st.isDirectory()) {
                continue;
            }
            String jobId = st.getPath().getName();
            if (activeJobs.contains(jobId)) {
                continue;
            }
            if ((nowMs - st.getModificationTime()) >= thresholdMs) {
                if (config.isDryRun()) {
                    LOG.info("[DRY-RUN] Would delete stale Flink checkpoint dir: {}", st.getPath());
                } else {
                    fs.delete(st.getPath(), true);
                    LOG.info("Deleted stale Flink checkpoint dir: {}", st.getPath());
                }
                deleted++;
            }
        }
        return deleted;
    }
}
