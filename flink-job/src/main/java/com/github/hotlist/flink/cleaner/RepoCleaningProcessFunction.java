package com.github.hotlist.flink.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.hotlist.flink.model.CleanedGitHubRepo;
import com.github.hotlist.flink.model.DirtyRecord;
import com.github.hotlist.flink.model.RawGitHubRepo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Cleans, normalizes, and computes derived metrics for `github-hot-repos` snapshots.
 * Malformed or invalid records are routed to {@link #DIRTY_REPO_TAG}.
 */
public class RepoCleaningProcessFunction extends ProcessFunction<String, CleanedGitHubRepo> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DirtyRecord> DIRTY_REPO_TAG = new OutputTag<>("dirty-repos") {};

    private final String expectedTopic;
    private final String partitionTimezone;
    private transient ObjectMapper mapper;
    private transient ZoneId zoneId;

    public RepoCleaningProcessFunction(String expectedTopic, String partitionTimezone) {
        this.expectedTopic = expectedTopic;
        this.partitionTimezone = partitionTimezone;
    }

    @Override
    public void open(OpenContext openContext) {
        initTransients();
    }

    private void initTransients() {
        if (mapper == null) {
            mapper = DataCleaningUtils.createObjectMapper();
        }
        if (zoneId == null) {
            zoneId = ZoneId.of(partitionTimezone);
        }
    }

    @Override
    public void processElement(String value, Context ctx, Collector<CleanedGitHubRepo> out) {
        CleaningOutcome outcome = cleanOne(value, System.currentTimeMillis());
        if (outcome.cleaned != null) {
            out.collect(outcome.cleaned);
        } else if (outcome.dirty != null) {
            ctx.output(DIRTY_REPO_TAG, outcome.dirty);
        }
    }

    /**
     * Clean a single raw JSON string. Exposed for direct unit testing.
     */
    public CleaningOutcome cleanOne(String rawJson, long nowMs) {
        initTransients();

        if (rawJson == null || rawJson.isBlank()) {
            return CleaningOutcome.dirty(buildDirty("EMPTY_INPUT", rawJson, nowMs));
        }

        try {
            JsonNode root = mapper.readTree(rawJson);
            if (!root.isObject()) {
                return CleaningOutcome.dirty(buildDirty("NOT_JSON_OBJECT", rawJson, nowMs));
            }

            JsonNode targetNode = root;
            if (root.has("topic") && root.has("payload") && root.get("payload").isObject()) {
                String wrappedTopic = root.get("topic").asText("");
                if (!wrappedTopic.isEmpty() && !wrappedTopic.equals(expectedTopic)) {
                    return CleaningOutcome.skipped();
                }
                targetNode = root.get("payload");
            }

            RawGitHubRepo raw = mapper.treeToValue(targetNode, RawGitHubRepo.class);
            if (raw.getSnapshotId() == null || raw.getSnapshotId().isBlank()) {
                return CleaningOutcome.dirty(buildDirty("MISSING_SNAPSHOT_ID", rawJson, nowMs));
            }
            if (raw.getRepoId() == null || raw.getRepoId() <= 0) {
                return CleaningOutcome.dirty(buildDirty("INVALID_REPO_ID", rawJson, nowMs));
            }
            String[] repoParts = DataCleaningUtils.splitRepoName(raw.getRepoName());
            if (repoParts == null) {
                return CleaningOutcome.dirty(buildDirty("INVALID_REPO_NAME", rawJson, nowMs));
            }

            long stars = raw.getStargazersCount() == null ? 0L : raw.getStargazersCount();
            long forks = raw.getForksCount() == null ? 0L : raw.getForksCount();
            long issues = raw.getOpenIssuesCount() == null ? 0L : raw.getOpenIssuesCount();
            long watchers = raw.getWatchersCount() == null ? stars : raw.getWatchersCount();
            if (stars < 0 || forks < 0 || issues < 0 || watchers < 0) {
                return CleaningOutcome.dirty(buildDirty("NEGATIVE_METRIC_COUNT", rawJson, nowMs));
            }

            long collectedTsMs = raw.getCollectedTsMs() != null
                    ? raw.getCollectedTsMs()
                    : DataCleaningUtils.parseIsoToEpochMs(raw.getCollectedAt());
            if (collectedTsMs <= 0) {
                collectedTsMs = nowMs;
            }

            long createdTsMs = DataCleaningUtils.parseIsoToEpochMs(raw.getCreatedAt());
            long ageDays = 1L;
            if (createdTsMs > 0 && collectedTsMs >= createdTsMs) {
                ageDays = Math.max(1L, TimeUnit.MILLISECONDS.toDays(collectedTsMs - createdTsMs));
            }

            double forkToStarRatio = stars > 0 ? DataCleaningUtils.round4((double) forks / stars) : 0.0;
            double issueToStarRatio = stars > 0 ? DataCleaningUtils.round4((double) issues / stars) : 0.0;
            double starsPerDay = DataCleaningUtils.round2((double) stars / ageDays);

            List<String> topics = DataCleaningUtils.normalizeTopics(raw.getTopics());
            String repoName = repoParts[0] + "/" + repoParts[1];

            CleanedGitHubRepo cleaned = new CleanedGitHubRepo();
            cleaned.setSnapshotId(raw.getSnapshotId().trim());
            cleaned.setQueryWindow(raw.getQueryWindow() == null ? "custom" : raw.getQueryWindow().trim());
            cleaned.setRank(raw.getRank() == null ? 0 : raw.getRank());

            cleaned.setRepoId(raw.getRepoId());
            cleaned.setRepoName(repoName);
            cleaned.setRepoOwner(repoParts[0]);
            cleaned.setRepoShortName(repoParts[1]);
            cleaned.setOwnerLogin(
                    (raw.getOwnerLogin() == null || raw.getOwnerLogin().isBlank())
                            ? repoParts[0]
                            : raw.getOwnerLogin().trim()
            );
            cleaned.setOwnerType(
                    (raw.getOwnerType() == null || raw.getOwnerType().isBlank())
                            ? "User"
                            : raw.getOwnerType().trim()
            );

            cleaned.setDescription(DataCleaningUtils.cleanSingleLineText(raw.getDescription(), 500));
            cleaned.setHtmlUrl(
                    (raw.getHtmlUrl() == null || raw.getHtmlUrl().isBlank())
                            ? "https://github.com/" + repoName
                            : raw.getHtmlUrl().trim()
            );
            cleaned.setLanguage(DataCleaningUtils.normalizeLanguage(raw.getLanguage()));
            cleaned.setTopicsCsv(String.join(",", topics));
            cleaned.setTopicCount(topics.size());
            cleaned.setLicenseSpdx(DataCleaningUtils.normalizeLicense(raw.getLicenseSpdx()));

            cleaned.setStargazersCount(stars);
            cleaned.setForksCount(forks);
            cleaned.setOpenIssuesCount(issues);
            cleaned.setWatchersCount(watchers);
            cleaned.setDefaultBranch(
                    (raw.getDefaultBranch() == null || raw.getDefaultBranch().isBlank())
                            ? "main"
                            : raw.getDefaultBranch().trim()
            );

            cleaned.setForkToStarRatio(forkToStarRatio);
            cleaned.setIssueToStarRatio(issueToStarRatio);
            cleaned.setRepoAgeDays(ageDays);
            cleaned.setStarsPerDay(starsPerDay);

            cleaned.setCreatedAt(raw.getCreatedAt() == null ? "" : raw.getCreatedAt().trim());
            cleaned.setUpdatedAt(raw.getUpdatedAt() == null ? "" : raw.getUpdatedAt().trim());
            cleaned.setPushedAt(raw.getPushedAt() == null ? "" : raw.getPushedAt().trim());
            cleaned.setCollectedAt(
                    (raw.getCollectedAt() == null || raw.getCollectedAt().isBlank())
                            ? DataCleaningUtils.formatUtcIso(collectedTsMs)
                            : raw.getCollectedAt().trim()
            );
            cleaned.setCollectedTsMs(collectedTsMs);
            cleaned.setCleanedAt(DataCleaningUtils.formatUtcIso(nowMs));
            cleaned.setDt(DataCleaningUtils.computePartitionDt(collectedTsMs, zoneId));
            cleaned.setHr(DataCleaningUtils.computePartitionHr(collectedTsMs, zoneId));

            return CleaningOutcome.cleaned(cleaned);
        } catch (Exception ex) {
            return CleaningOutcome.dirty(buildDirty("JSON_PARSE_ERROR: " + ex.getClass().getSimpleName(), rawJson, nowMs));
        }
    }

    private DirtyRecord buildDirty(String reason, String rawPayload, long nowMs) {
        String truncated = rawPayload == null ? "" : DataCleaningUtils.cleanSingleLineText(rawPayload, 2000);
        return new DirtyRecord(
                expectedTopic,
                reason,
                truncated,
                DataCleaningUtils.formatUtcIso(nowMs),
                nowMs,
                DataCleaningUtils.computePartitionDt(nowMs, zoneId),
                DataCleaningUtils.computePartitionHr(nowMs, zoneId)
        );
    }

    public static final class CleaningOutcome {
        public final CleanedGitHubRepo cleaned;
        public final DirtyRecord dirty;
        public final boolean skipped;

        private CleaningOutcome(CleanedGitHubRepo cleaned, DirtyRecord dirty, boolean skipped) {
            this.cleaned = cleaned;
            this.dirty = dirty;
            this.skipped = skipped;
        }

        public static CleaningOutcome cleaned(CleanedGitHubRepo record) {
            return new CleaningOutcome(record, null, false);
        }

        public static CleaningOutcome dirty(DirtyRecord dirty) {
            return new CleaningOutcome(null, dirty, false);
        }

        public static CleaningOutcome skipped() {
            return new CleaningOutcome(null, null, true);
        }
    }
}
