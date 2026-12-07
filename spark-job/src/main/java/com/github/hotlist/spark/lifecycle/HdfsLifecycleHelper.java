package com.github.hotlist.spark.lifecycle;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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
            "RUNNING", "RESTARTING", "CREATED", "INITIALIZING", "RECONCILING"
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
        if (fileName == null || !fileName.contains(".inprogress.")) {
            return false;
        }
        if (partDate != null) {
            if (!partDate.isBefore(anchorDate)) {
                return false;
            }
            if (orphanHours <= 0) {
                return true;
            }
            // Past-day partition: require at least 1 hour untouched after midnight for extra safety
            return (nowMs - modTimeMs) >= 3_600_000L;
        }
        long thresholdMs = Math.max(1, orphanHours) * 3_600_000L;
        return (nowMs - modTimeMs) >= thresholdMs;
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
            if (jobs.isArray()) {
                for (JsonNode job : jobs) {
                    String jid = job.path("jid").asText("");
                    String state = job.path("state").asText("").toUpperCase();
                    if (!jid.isBlank() && ACTIVE_FLINK_STATES.contains(state)) {
                        active.add(jid);
                    }
                }
            }
            return Optional.of(active);
        } catch (Exception ex) {
            LOG.warn("Failed to query Flink REST API ({}): {}; skipping checkpoint purge.", flinkRestUrl, ex.getMessage());
            return Optional.empty();
        }
    }
}
