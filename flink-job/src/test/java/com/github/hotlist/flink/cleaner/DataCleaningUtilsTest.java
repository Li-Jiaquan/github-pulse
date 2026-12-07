package com.github.hotlist.flink.cleaner;

import org.junit.jupiter.api.Test;

import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DataCleaningUtilsTest {

    @Test
    void testCleanSingleLineText() {
        String raw = "  Hello\r\n\tWorld   from\nFlink  ";
        assertEquals("Hello World from Flink", DataCleaningUtils.cleanSingleLineText(raw, 100));
        assertEquals("Hello Worl", DataCleaningUtils.cleanSingleLineText(raw, 10));
        assertEquals("", DataCleaningUtils.cleanSingleLineText(null, 50));
    }

    @Test
    void testSplitRepoName() {
        assertArrayEquals(new String[]{"apache", "flink"}, DataCleaningUtils.splitRepoName("apache/flink"));
        assertNull(DataCleaningUtils.splitRepoName("invalid-repo"));
        assertNull(DataCleaningUtils.splitRepoName("/missing-owner"));
        assertNull(DataCleaningUtils.splitRepoName("owner/"));
        assertNull(DataCleaningUtils.splitRepoName("a/b/c"));
    }

    @Test
    void testBotDetection() {
        assertTrue(DataCleaningUtils.isBotAccount("dependabot[bot]"));
        assertTrue(DataCleaningUtils.isBotAccount("renovate"));
        assertTrue(DataCleaningUtils.isBotAccount("release-bot"));
        assertFalse(DataCleaningUtils.isBotAccount("torvalds"));
    }

    @Test
    void testCategoryAndBranchExtraction() {
        assertEquals("ENGAGEMENT", DataCleaningUtils.classifyEventCategory("WatchEvent"));
        assertEquals("CODE", DataCleaningUtils.classifyEventCategory("PushEvent"));
        assertEquals("COLLABORATION", DataCleaningUtils.classifyEventCategory("PullRequestEvent"));
        assertEquals("RELEASE", DataCleaningUtils.classifyEventCategory("ReleaseEvent"));
        assertEquals("OTHER", DataCleaningUtils.classifyEventCategory("GollumEvent"));

        assertEquals("main", DataCleaningUtils.extractBranchOrTag("refs/heads/main"));
        assertEquals("v1.2.0", DataCleaningUtils.extractBranchOrTag("refs/tags/v1.2.0"));
    }

    @Test
    void testNormalizeTopicsAndPartitions() {
        assertEquals(List.of("kafka", "flink", "bigdata"),
                DataCleaningUtils.normalizeTopics(List.of(" Kafka ", "flink", "KAFKA", "", "bigdata")));
        assertEquals("Unknown", DataCleaningUtils.normalizeLanguage(null));
        assertEquals("None", DataCleaningUtils.normalizeLicense("NOASSERTION"));

        long ts = DataCleaningUtils.parseIsoToEpochMs("2026-12-07T15:05:00Z");
        assertEquals("2026-12-07", DataCleaningUtils.computePartitionDt(ts, ZoneId.of("UTC")));
        assertEquals("15", DataCleaningUtils.computePartitionHr(ts, ZoneId.of("UTC")));
        assertEquals("23", DataCleaningUtils.computePartitionHr(ts, ZoneId.of("Asia/Shanghai")));
    }
}
