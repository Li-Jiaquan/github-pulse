package com.github.hotlist.spark.lifecycle;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure decision logic and HDFS filesystem helpers for partition TTL expiration,
 * orphan Flink {@code .inprogress} detection, and active Flink JobID lookup.
 */
public final class HdfsLifecycleHelper {

    private static final Logger LOG = LoggerFactory.getLogger(HdfsLifecycleHelper.class);
    private static final Pattern DT_PARTITION_PATTERN = Pattern.compile("^dt=(\\d{4}-\\d{2}-\\d{2})$");
    private static final Set<String> ACTIVE_FLINK_STATES = Set.of(
            "RUNNING", "RESTARTING", "CREATED", "INITIALIZING", "RECONCILING", "FAILING", "CANCELLING", "SUSPENDED"
    );
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HdfsLifecycleHelper() {}

    public static Optional<LocalDate> parsePartitionDate(String dirName) {
        if (dirName == null) {
            return Optional.empty();
        }
        Matcher matcher = DT_PARTITION_PATTERN.matcher(dirName.trim());
        if (!matcher.matches()) {
            return Optional.empty();
        }
        try {
            return Optional.of(LocalDate.parse(matcher.group(1)));
        } catch (Exception ex) {
            return Optional.empty();
        }
    }

    public static boolean isExpired(LocalDate partDate, LocalDate anchorDate, int retentionDays) {
        if (partDate == null || anchorDate == null || retentionDays <= 0) {
            return false;
        }
        return partDate.isBefore(anchorDate.minusDays(retentionDays));
    }

    /**
     * Determines whether a Flink FileSink {@code .inprogress.} file is safe to delete as an orphan.
     * Safety guarantee: NEVER returns true for files inside today's or future partitions ({@code dt >= anchorDate}).
     */
    public static boolean isOrphanInprogress(
            String fileName,
            LocalDate partDate,
            LocalDate anchorDate,
            long modTimeMs,
            long nowMs,
            int orphanHours) {
        return orphanHours > 0
                && partDate != null && partDate.isBefore(anchorDate)
                && fileName != null && fileName.contains(".inprogress.")
                && nowMs - modTimeMs >= orphanHours * 3_600_000L;
    }

    @FunctionalInterface
    public interface WarehouseLock extends AutoCloseable {
        @Override
        void close() throws IOException;
    }

    public static WarehouseLock lockWarehouse(FileSystem fs, Path dwdRoot) throws IOException {
        fs.mkdirs(dwdRoot);
        Path lockPath = fs.makeQualified(new Path(dwdRoot, "_spark_warehouse.lock"));
        if ("file".equals(lockPath.toUri().getScheme())) {
            FileChannel channel = FileChannel.open(java.nio.file.Path.of(lockPath.toUri()),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            try {
                FileLock lock = channel.tryLock();
                if (lock == null) {
                    throw new IOException("Another Spark job is using " + dwdRoot);
                }
                return channel::close;
            } catch (IOException | RuntimeException failure) {
                channel.close();
                throw failure;
            }
        }
        // An unclean HDFS shutdown leaves the marker for the operator to verify before unlocking.
        try (var lock = fs.create(lockPath, false)) {
            lock.writeUTF("Spark warehouse lock");
        }
        return () -> {
            if (!fs.delete(lockPath, false)) {
                throw new IOException("Could not release warehouse lock " + lockPath);
            }
        };
    }

    public static void renameWithoutOverwrite(FileSystem fs, Path source, Path target) throws IOException {
        Path qualifiedSource = fs.makeQualified(source);
        Path qualifiedTarget = fs.makeQualified(target);
        if ("file".equals(qualifiedSource.toUri().getScheme())) {
            Files.move(java.nio.file.Path.of(qualifiedSource.toUri()), java.nio.file.Path.of(qualifiedTarget.toUri()));
        } else {
            FileContext.getFileContext(fs.getUri(), fs.getConf())
                    .rename(qualifiedSource, qualifiedTarget, Options.Rename.NONE);
        }
    }

    public static void recoverCompactionBackups(FileSystem fs, Path dwdRoot, String table, boolean dryRun)
            throws IOException {
        Path backupRoot = new Path(new Path(dwdRoot, "_compaction_tmp"), table);
        if (!fs.exists(backupRoot)) {
            return;
        }
        for (FileStatus status : fs.listStatus(backupRoot)) {
            String file = status.getPath().getName();
            if (!status.isDirectory() || !file.endsWith(".bak")) {
                continue;
            }
            String partitionName = file.substring(0, file.length() - 4);
            if (parsePartitionDate(partitionName).isEmpty()) {
                continue;
            }
            Path partition = new Path(new Path(dwdRoot, table), partitionName);
            if (fs.exists(partition)) {
                throw new IOException("Compaction recovery found both " + partition + " and "
                        + status.getPath() + "; preserve both and reconcile their contents before retrying");
            }
            if (dryRun) {
                LOG.info("[DRY-RUN] Would restore {} from {}", partition, status.getPath());
            } else {
                renameWithoutOverwrite(fs, status.getPath(), partition);
                LOG.warn("Restored interrupted compaction from {}", status.getPath());
            }
        }
    }

    public static TreeMap<LocalDate, Path> listPartitionDates(FileSystem fs, Path tableDir) throws IOException {
        TreeMap<LocalDate, Path> result = new TreeMap<>();
        if (!fs.exists(tableDir)) {
            return result;
        }
        for (FileStatus status : fs.listStatus(tableDir)) {
            if (!status.isDirectory()) {
                continue;
            }
            parsePartitionDate(status.getPath().getName())
                    .ifPresent(date -> result.put(date, status.getPath()));
        }
        return result;
    }

    /**
     * Queries Flink REST API {@code /jobs/overview} to find active job IDs whose checkpoint directories must be protected.
     * Returns {@link Optional#empty()} if URL is blank or Flink REST is unreachable (fail-safe: skip checkpoint purge).
     */
    public static Optional<Set<String>> fetchActiveFlinkJobIds(String flinkRestUrl) {
        if (flinkRestUrl == null || flinkRestUrl.isBlank()) {
            return Optional.empty();
        }
        try {
            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();
            String url = flinkRestUrl.endsWith("/") ? flinkRestUrl + "jobs/overview" : flinkRestUrl + "/jobs/overview";
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(8))
                    .GET()
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                LOG.warn("Flink REST API returned HTTP {} from {}; skipping checkpoint purge.", resp.statusCode(), url);
                return Optional.empty();
            }
            JsonNode root = MAPPER.readTree(resp.body());
            Set<String> active = new HashSet<>();
            JsonNode jobs = root.path("jobs");
            if (!jobs.isArray()) {
                return Optional.empty();
            }
            for (JsonNode job : jobs) {
                String jid = job.path("jid").asText("");
                String state = job.path("state").asText("");
                if (jid.isBlank() || state.isBlank()) {
                    return Optional.empty();
                }
                if (ACTIVE_FLINK_STATES.contains(state)) {
                    active.add(jid);
                }
            }
            return Optional.of(active);
        } catch (Exception ex) {
            LOG.warn("Failed to query Flink REST API ({}): {}; skipping checkpoint purge.", flinkRestUrl, ex.getMessage());
            return Optional.empty();
        }
    }
}
