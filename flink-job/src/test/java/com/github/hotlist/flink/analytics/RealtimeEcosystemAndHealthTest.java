package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.CleanedGitHubRepo;
import com.github.hotlist.flink.model.DailyLanguageMetric;
import com.github.hotlist.flink.model.DailyOverviewMetric;
import com.github.hotlist.flink.model.DailyRisingRepoMetric;
import com.github.hotlist.flink.model.DailyTopicMetric;
import com.github.hotlist.flink.model.PipelineHealthMetric;
import com.github.hotlist.flink.model.PipelineSignal;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RealtimeEcosystemAndHealthTest {

    @Test
    void testRepoLanguageEnrichFunction() throws Exception {
        RepoLanguageEnrichFunction fn = new RepoLanguageEnrichFunction();
        KeyedCoProcessOperator<String, CleanedGitHubEvent, CleanedGitHubRepo, CleanedGitHubEvent> op =
                new KeyedCoProcessOperator<>(fn);

        try (KeyedTwoInputStreamOperatorTestHarness<String, CleanedGitHubEvent, CleanedGitHubRepo, CleanedGitHubEvent> harness =
                     new KeyedTwoInputStreamOperatorTestHarness<>(
                             op,
                             CleanedGitHubEvent::getRepoName,
                             CleanedGitHubRepo::getRepoName,
                             Types.STRING)) {
            harness.open();

            CleanedGitHubRepo repo = new CleanedGitHubRepo();
            repo.setRepoName("apache/flink");
            repo.setLanguage("Java");
            harness.processElement2(repo, 100L);

            CleanedGitHubEvent evt = new CleanedGitHubEvent();
            evt.setEventId("e1");
            evt.setRepoName("apache/flink");
            harness.processElement1(evt, 200L);

            List<CleanedGitHubEvent> out = harness.extractOutputValues();
            assertEquals(1, out.size());
            assertEquals("Java", out.get(0).getLanguage());
        }
    }

    @Test
    void testDailyOverviewStarForkAndBucketTime() throws Exception {
        DailyOverviewProcessFunction fn = new DailyOverviewProcessFunction(5, "UTC");
        KeyedProcessOperator<String, CleanedGitHubEvent, DailyOverviewMetric> op = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, CleanedGitHubEvent, DailyOverviewMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(op, CleanedGitHubEvent::getDt, Types.STRING)) {
            harness.open();

            CleanedGitHubEvent star = new CleanedGitHubEvent();
            star.setDt("2026-12-07");
            star.setRepoName("org/a");
            star.setEventType("WatchEvent");
            star.setEventCategory("ENGAGEMENT");
            star.setHeatWeight(3.0);

            CleanedGitHubEvent fork = new CleanedGitHubEvent();
            fork.setDt("2026-12-07");
            fork.setRepoName("org/b");
            fork.setEventType("ForkEvent");
            fork.setEventCategory("ENGAGEMENT");
            fork.setHeatWeight(4.0);

            harness.setProcessingTime(60_000L);
            harness.processElement(star, 60_000L);
            harness.processElement(fork, 70_000L);

            harness.setProcessingTime(300_000L); // 00:05 UTC
            List<DailyOverviewMetric> out = harness.extractOutputValues();
            assertEquals(1, out.size());
            assertEquals(1L, out.get(0).getStarEvents());
            assertEquals(1L, out.get(0).getForkEvents());
            assertEquals("00:05", out.get(0).getBucketTime());
        }
    }

    @Test
    void testDailyRepoEcosystemRisingLanguageAndTopics() throws Exception {
        DailyRepoEcosystemProcessFunction fn = new DailyRepoEcosystemProcessFunction(10, 10, 100L, "UTC");
        KeyedProcessOperator<String, CleanedGitHubRepo, DailyRisingRepoMetric> op = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, CleanedGitHubRepo, DailyRisingRepoMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(op, CleanedGitHubRepo::getDt, Types.STRING)) {
            harness.open();

            CleanedGitHubRepo r1 = new CleanedGitHubRepo();
            r1.setDt("2026-12-07");
            r1.setRepoId(1L);
            r1.setRepoName("org/fast");
            r1.setHtmlUrl("https://github.com/org/fast");
            r1.setLanguage("Python");
            r1.setDescription("Fast AI");
            r1.setTopicsCsv("ai-agent,llm");
            r1.setStargazersCount(1000L);
            r1.setForksCount(100L);
            r1.setForkToStarRatio(0.1);
            r1.setRepoAgeDays(2L);
            r1.setStarsPerDay(500.0);
            r1.setCollectedTsMs(1000L);

            CleanedGitHubRepo r2 = new CleanedGitHubRepo();
            r2.setDt("2026-12-07");
            r2.setRepoId(2L);
            r2.setRepoName("org/steady");
            r2.setHtmlUrl("https://github.com/org/steady");
            r2.setLanguage("Rust");
            r2.setDescription("Steady tool");
            r2.setTopicsCsv("llm,rust");
            r2.setStargazersCount(600L);
            r2.setForksCount(60L);
            r2.setForkToStarRatio(0.1);
            r2.setRepoAgeDays(3L);
            r2.setStarsPerDay(200.0);
            r2.setCollectedTsMs(1000L);

            harness.setProcessingTime(1000L);
            harness.processElement(r1, 1000L);
            harness.processElement(r2, 1010L);
            harness.setProcessingTime(1200L);

            List<DailyRisingRepoMetric> rising = harness.extractOutputValues();
            assertEquals(2, rising.size());
            assertEquals("org/fast", rising.get(0).getRepoName());
            assertEquals(1, rising.get(0).getRank());

            var langRecords = harness.getSideOutput(DailyRepoEcosystemProcessFunction.LANGUAGE_STATS_TAG);
            assertNotNull(langRecords);
            assertEquals(2, langRecords.size());

            var topicRecords = harness.getSideOutput(DailyRepoEcosystemProcessFunction.TOPIC_STATS_TAG);
            assertNotNull(topicRecords);
            List<DailyTopicMetric> topics = topicRecords.stream().map(r -> r.getValue()).toList();
            assertEquals(3, topics.size());
            assertEquals("llm", topics.get(0).getTopic());
            assertEquals(2L, topics.get(0).getRepoCount());
        }
    }

    @Test
    void testPipelineHealthProcessFunction() throws Exception {
        PipelineHealthProcessFunction fn = new PipelineHealthProcessFunction(5, "UTC");
        KeyedProcessOperator<String, PipelineSignal, PipelineHealthMetric> op = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, PipelineSignal, PipelineHealthMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(op, PipelineSignal::getDt, Types.STRING)) {
            harness.open();

            harness.setProcessingTime(60_000L);
            harness.processElement(new PipelineSignal("2026-12-07", "22", "PASSED"), 60_000L);
            harness.processElement(new PipelineSignal("2026-12-07", "22", "PASSED"), 61_000L);
            harness.processElement(new PipelineSignal("2026-12-07", "22", "PASSED"), 62_000L);
            harness.processElement(new PipelineSignal("2026-12-07", "22", "DUPLICATE"), 63_000L);
            harness.processElement(new PipelineSignal("2026-12-07", "22", "DIRTY"), 64_000L);

            harness.setProcessingTime(300_000L);
            List<PipelineHealthMetric> out = harness.extractOutputValues();
            assertEquals(1, out.size());
            PipelineHealthMetric hm = out.get(0);
            assertEquals("dt=2026-12-07 / hr=22", hm.getCurrentPartition());
            assertEquals(4L, hm.getEventsReceived());
            assertEquals(3L, hm.getEventsPassed());
            assertEquals(1L, hm.getEventsDuplicateDropped());
            assertEquals(1L, hm.getDirtyRecordCount());
            assertEquals(75.0, hm.getDedupHitRatePct());
        }
    }
}
