package com.github.hotlist.flink.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.DirtyRecord;
import com.github.hotlist.flink.model.RawGitHubEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.ZoneId;

/**
 * Cleans, enriches, and validates raw JSON messages from the `github-events` Kafka topic.
 * Malformed or invalid records are routed to {@link #DIRTY_EVENT_TAG}.
 */
public class EventCleaningProcessFunction extends ProcessFunction<String, CleanedGitHubEvent> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DirtyRecord> DIRTY_EVENT_TAG = new OutputTag<>("dirty-events") {};

    private final String expectedTopic;
    private final String partitionTimezone;
    private transient ObjectMapper mapper;
    private transient ZoneId zoneId;

    public EventCleaningProcessFunction(String expectedTopic, String partitionTimezone) {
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
    public void processElement(String value, Context ctx, Collector<CleanedGitHubEvent> out) {
        CleaningOutcome outcome = cleanOne(value, System.currentTimeMillis());
        if (outcome.cleaned != null) {
            out.collect(outcome.cleaned);
        } else if (outcome.dirty != null) {
            ctx.output(DIRTY_EVENT_TAG, outcome.dirty);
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

            RawGitHubEvent raw = mapper.treeToValue(targetNode, RawGitHubEvent.class);
            if (raw.getEventId() == null || raw.getEventId().isBlank()) {
                return CleaningOutcome.dirty(buildDirty("MISSING_EVENT_ID", rawJson, nowMs));
            }
            if (raw.getEventType() == null || raw.getEventType().isBlank()) {
                return CleaningOutcome.dirty(buildDirty("MISSING_EVENT_TYPE", rawJson, nowMs));
            }

            String[] repoParts = DataCleaningUtils.splitRepoName(raw.getRepoName());
            if (repoParts == null) {
                return CleaningOutcome.dirty(buildDirty("INVALID_REPO_NAME", rawJson, nowMs));
            }

            long eventTsMs = raw.getEventTsMs() != null ? raw.getEventTsMs() : DataCleaningUtils.parseIsoToEpochMs(raw.getEventTime());
            if (eventTsMs <= 0) {
                return CleaningOutcome.dirty(buildDirty("INVALID_EVENT_TIME", rawJson, nowMs));
            }

            long collectedTsMs = raw.getCollectedTsMs() != null ? raw.getCollectedTsMs() : DataCleaningUtils.parseIsoToEpochMs(raw.getCollectedAt());
            if (collectedTsMs <= 0) {
                collectedTsMs = nowMs;
            }

            String eventType = raw.getEventType().trim();
            String repoName = repoParts[0] + "/" + repoParts[1];
            String actorLogin = raw.getActorLogin() == null ? "" : raw.getActorLogin().trim();
            String ref = raw.getRef() == null ? "" : raw.getRef().trim();

            CleanedGitHubEvent cleaned = new CleanedGitHubEvent();
            cleaned.setEventId(raw.getEventId().trim());
            cleaned.setEventType(eventType);
            cleaned.setEventCategory(DataCleaningUtils.classifyEventCategory(eventType));
            cleaned.setAction(raw.getAction() == null ? "" : raw.getAction().trim());

            cleaned.setRepoId(raw.getRepoId() == null ? 0L : raw.getRepoId());
            cleaned.setRepoName(repoName);
            cleaned.setRepoOwner(repoParts[0]);
            cleaned.setRepoShortName(repoParts[1]);
            cleaned.setRepoUrl(
                    (raw.getRepoUrl() == null || raw.getRepoUrl().isBlank())
                            ? "https://github.com/" + repoName
                            : raw.getRepoUrl().trim()
            );

            cleaned.setActorId(raw.getActorId() == null ? 0L : raw.getActorId());
            cleaned.setActorLogin(actorLogin);
            cleaned.setBot(DataCleaningUtils.isBotAccount(actorLogin));
            cleaned.setOrgLogin(raw.getOrgLogin() == null ? "" : raw.getOrgLogin().trim());
            cleaned.setPublic(raw.getIsPublic() == null || raw.getIsPublic());

            cleaned.setEventTime(
                    (raw.getEventTime() == null || raw.getEventTime().isBlank())
                            ? DataCleaningUtils.formatUtcIso(eventTsMs)
                            : raw.getEventTime().trim()
            );
            cleaned.setEventTsMs(eventTsMs);
            cleaned.setCollectedAt(
                    (raw.getCollectedAt() == null || raw.getCollectedAt().isBlank())
                            ? DataCleaningUtils.formatUtcIso(collectedTsMs)
                            : raw.getCollectedAt().trim()
            );
            cleaned.setCollectedTsMs(collectedTsMs);
            cleaned.setIngestLatencyMs(Math.max(0L, collectedTsMs - eventTsMs));

            cleaned.setCommitCount(raw.getCommitCount() == null ? 0 : Math.max(0, raw.getCommitCount()));
            cleaned.setRef(ref);
            cleaned.setBranchOrTag(DataCleaningUtils.extractBranchOrTag(ref));
            cleaned.setPrNumber(raw.getPrNumber() == null ? 0 : raw.getPrNumber());
            cleaned.setPrMerged(Boolean.TRUE.equals(raw.getPrMerged()));
            cleaned.setIssueNumber(raw.getIssueNumber() == null ? 0 : raw.getIssueNumber());
            cleaned.setForkeeFullName(raw.getForkeeFullName() == null ? "" : raw.getForkeeFullName().trim());
            cleaned.setReleaseTag(raw.getReleaseTag() == null ? "" : raw.getReleaseTag().trim());

            double weight = (raw.getHeatWeight() != null && raw.getHeatWeight() > 0)
                    ? raw.getHeatWeight()
                    : DataCleaningUtils.defaultHeatWeight(eventType);
            cleaned.setHeatWeight(weight);
            cleaned.setCleanedAt(DataCleaningUtils.formatUtcIso(nowMs));
            cleaned.setDt(DataCleaningUtils.computePartitionDt(eventTsMs, zoneId));
            cleaned.setHr(DataCleaningUtils.computePartitionHr(eventTsMs, zoneId));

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

    /**
     * Outcome wrapper for unit testing without needing a Flink harness.
     */
    public static final class CleaningOutcome {
        public final CleanedGitHubEvent cleaned;
        public final DirtyRecord dirty;
        public final boolean skipped;

        private CleaningOutcome(CleanedGitHubEvent cleaned, DirtyRecord dirty, boolean skipped) {
            this.cleaned = cleaned;
            this.dirty = dirty;
            this.skipped = skipped;
        }

        public static CleaningOutcome cleaned(CleanedGitHubEvent record) {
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
