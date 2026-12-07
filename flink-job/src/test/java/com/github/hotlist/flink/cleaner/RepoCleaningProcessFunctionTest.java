package com.github.hotlist.flink.cleaner;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RepoCleaningProcessFunctionTest {

    private static final long NOW_MS = 1796650000000L;

    @Test
    void testCleanValidRepoAndDerivedMetrics() {
        RepoCleaningProcessFunction fn = new RepoCleaningProcessFunction("github-hot-repos", "UTC");

        String json = """
                {
                  "snapshot_id": "daily_rising_100",
                  "query_window": "daily_rising",
                  "rank": 1,
                  "repo_id": 555,
                  "repo_name": "ai-lab/stream-viz",
                  "owner_login": "ai-lab",
                  "owner_type": "Organization",
                  "description": "Line 1\\n\\tLine 2   with spaces",
                  "html_url": "https://github.com/ai-lab/stream-viz",
                  "language": null,
                  "topics": ["Flink", "kafka", "flink"],
                  "license_spdx": "NOASSERTION",
                  "stargazers_count": 1000,
                  "forks_count": 250,
                  "open_issues_count": 50,
                  "watchers_count": 1000,
                  "default_branch": "main",
                  "created_at": "2026-12-05T12:00:00Z",
                  "updated_at": "2026-12-07T12:00:00Z",
                  "pushed_at": "2026-12-07T12:00:00Z",
                  "collected_at": "2026-12-07T12:00:00Z",
                  "collected_ts_ms": 1796644800000
                }
                """;

        RepoCleaningProcessFunction.CleaningOutcome out = fn.cleanOne(json, NOW_MS);
        assertNotNull(out.cleaned);
        assertNull(out.dirty);
        assertEquals("Line 1 Line 2 with spaces", out.cleaned.getDescription());
        assertEquals("Unknown", out.cleaned.getLanguage());
        assertEquals("None", out.cleaned.getLicenseSpdx());
        assertEquals("flink,kafka", out.cleaned.getTopicsCsv());
        assertEquals(2, out.cleaned.getTopicCount());
        assertEquals(0.25, out.cleaned.getForkToStarRatio());
        assertEquals(0.05, out.cleaned.getIssueToStarRatio());
        assertEquals(2L, out.cleaned.getRepoAgeDays());
        assertEquals(500.0, out.cleaned.getStarsPerDay());
        assertFalse(out.cleaned.toTsv().contains("\n"));
    }

    @Test
    void testDirtyRepoRouting() {
        RepoCleaningProcessFunction fn = new RepoCleaningProcessFunction("github-hot-repos", "UTC");

        assertEquals("MISSING_SNAPSHOT_ID", fn.cleanOne("{\"repo_id\":1}", NOW_MS).dirty.getErrorReason());
        assertEquals("INVALID_REPO_ID", fn.cleanOne("{\"snapshot_id\":\"s1\",\"repo_id\":0}", NOW_MS).dirty.getErrorReason());
        assertEquals("NEGATIVE_METRIC_COUNT", fn.cleanOne(
                "{\"snapshot_id\":\"s1\",\"repo_id\":1,\"repo_name\":\"a/b\",\"stargazers_count\":-5}",
                NOW_MS).dirty.getErrorReason());
    }
}
