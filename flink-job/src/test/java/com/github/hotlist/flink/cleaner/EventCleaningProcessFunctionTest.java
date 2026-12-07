package com.github.hotlist.flink.cleaner;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class EventCleaningProcessFunctionTest {

    private static final long NOW_MS = 1796650000000L;

    @Test
    void testCleanValidWatchAndPushEvents() {
        EventCleaningProcessFunction fn = new EventCleaningProcessFunction("github-events", "UTC");

        String watchJson = """
                {
                  "event_id": "1001",
                  "event_type": "WatchEvent",
                  "action": "started",
                  "repo_id": 99,
                  "repo_name": "apache/flink",
                  "repo_url": "https://github.com/apache/flink",
                  "actor_id": 42,
                  "actor_login": "dependabot[bot]",
                  "org_login": "apache",
                  "is_public": true,
                  "event_time": "2026-12-07T12:00:00Z",
                  "event_ts_ms": 1796644800000,
                  "collected_at": "2026-12-07T12:00:05Z",
                  "collected_ts_ms": 1796644805000,
                  "heat_weight": 3.0
                }
                """;

        EventCleaningProcessFunction.CleaningOutcome out = fn.cleanOne(watchJson, NOW_MS);
        assertNotNull(out.cleaned);
        assertNull(out.dirty);
        assertEquals("ENGAGEMENT", out.cleaned.getEventCategory());
        assertEquals("apache", out.cleaned.getRepoOwner());
        assertEquals("flink", out.cleaned.getRepoShortName());
        assertTrue(out.cleaned.isBot());
        assertEquals(5000L, out.cleaned.getIngestLatencyMs());
        assertEquals("2026-12-07", out.cleaned.getDt());
        assertEquals("12", out.cleaned.getHr());
    }

    @Test
    void testUnwrapsDryRunEnvelopeAndSkipsOtherTopic() {
        EventCleaningProcessFunction fn = new EventCleaningProcessFunction("github-events", "UTC");

        String wrappedSameTopic = """
                {
                  "topic": "github-events",
                  "key": "org/app",
                  "payload": {
                    "event_id": "2001",
                    "event_type": "PushEvent",
                    "repo_id": 10,
                    "repo_name": "org/app",
                    "actor_id": 1,
                    "actor_login": "alice",
                    "event_time": "2026-12-07T08:30:00Z",
                    "ref": "refs/heads/main",
                    "commit_count": 3
                  }
                }
                """;
        EventCleaningProcessFunction.CleaningOutcome ok = fn.cleanOne(wrappedSameTopic, NOW_MS);
        assertNotNull(ok.cleaned);
        assertEquals("main", ok.cleaned.getBranchOrTag());
        assertEquals(3, ok.cleaned.getCommitCount());

        String wrappedOtherTopic = """
                {
                  "topic": "github-hot-repos",
                  "key": "org/app",
                  "payload": {"snapshot_id": "s1"}
                }
                """;
        EventCleaningProcessFunction.CleaningOutcome skipped = fn.cleanOne(wrappedOtherTopic, NOW_MS);
        assertTrue(skipped.skipped);
        assertNull(skipped.cleaned);
        assertNull(skipped.dirty);
    }

    @Test
    void testDirtyRoutingForMalformedAndInvalidEvents() {
        EventCleaningProcessFunction fn = new EventCleaningProcessFunction("github-events", "UTC");

        assertEquals("EMPTY_INPUT", fn.cleanOne("  ", NOW_MS).dirty.getErrorReason());
        assertTrue(fn.cleanOne("{not-json", NOW_MS).dirty.getErrorReason().startsWith("JSON_PARSE_ERROR"));
        assertEquals("MISSING_EVENT_ID", fn.cleanOne("{\"event_type\":\"WatchEvent\"}", NOW_MS).dirty.getErrorReason());
        assertEquals("INVALID_REPO_NAME", fn.cleanOne("{\"event_id\":\"1\",\"event_type\":\"WatchEvent\",\"repo_name\":\"bad\"}", NOW_MS).dirty.getErrorReason());
        assertEquals("INVALID_EVENT_TIME", fn.cleanOne("{\"event_id\":\"1\",\"event_type\":\"WatchEvent\",\"repo_name\":\"a/b\",\"event_time\":\"bad\"}", NOW_MS).dirty.getErrorReason());
    }
}
