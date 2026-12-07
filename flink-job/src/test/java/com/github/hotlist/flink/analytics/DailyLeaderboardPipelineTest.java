package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.DailyOverviewMetric;
import com.github.hotlist.flink.model.DailyRepoMetric;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DailyLeaderboardPipelineTest {

    private static CleanedGitHubEvent makeEvent(
            String id,
            String dt,
            String repoName,
            String eventType,
            String category,
            double heatWeight,
            boolean isBot,
            long latencyMs) {
        CleanedGitHubEvent e = new CleanedGitHubEvent();
        e.setEventId(id);
        e.setDt(dt);
        e.setHr("10");
        e.setRepoId(100L);
        e.setRepoName(repoName);
        e.setRepoOwner(repoName.split("/")[0]);
        e.setRepoShortName(repoName.split("/")[1]);
        e.setRepoUrl("https://github.com/" + repoName);
        e.setEventType(eventType);
        e.setEventCategory(category);
        e.setHeatWeight(heatWeight);
        e.setBot(isBot);
        e.setCommitCount("PushEvent".equals(eventType) ? 3 : 0);
        e.setIngestLatencyMs(latencyMs);
        return e;
    }

    @Test
    void testDailyRepoStats5MinUpdatesAndMidnightReset() throws Exception {
        DailyRepoStatsProcessFunction fn = new DailyRepoStatsProcessFunction(5, "UTC");
        KeyedProcessOperator<String, CleanedGitHubEvent, DailyRepoMetric> operator = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, CleanedGitHubEvent, DailyRepoMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             operator,
                             e -> e.getDt() + "|" + e.getRepoName(),
                             Types.STRING)) {
            harness.open();

            // Day 1, first 5-min window [00:00, 00:05)
            harness.setProcessingTime(60_000L); // 00:01:00
            harness.processElement(makeEvent("1", "2026-12-07", "org/a", "WatchEvent", "ENGAGEMENT", 3.0, false, 100L), 60_000L);
            harness.processElement(makeEvent("2", "2026-12-07", "org/a", "PushEvent", "CODE", 1.5, false, 200L), 120_000L);

            // Advance to 00:05:00 -> emits first 5-min update
            harness.setProcessingTime(300_000L);
            List<DailyRepoMetric> out1 = harness.extractOutputValues();
            assertEquals(1, out1.size());
            assertEquals("2026-12-07", out1.get(0).getStatDate());
            assertEquals(4.5, out1.get(0).getTotalHeatScore());
            assertEquals(2L, out1.get(0).getTotalEvents());
            assertEquals(3L, out1.get(0).getTotalCommits());

            // Day 1, second 5-min window [00:05, 00:10) -> cumulative
            harness.setProcessingTime(360_000L);
            harness.processElement(makeEvent("3", "2026-12-07", "org/a", "ForkEvent", "ENGAGEMENT", 4.0, false, 150L), 360_000L);
            harness.setProcessingTime(600_000L);
            List<DailyRepoMetric> out2 = harness.extractOutputValues();
            assertEquals(2, out2.size());
            assertEquals(8.5, out2.get(1).getTotalHeatScore());
            assertEquals(3L, out2.get(1).getTotalEvents());

            // Day 2 (after 00:00 reset) -> fresh state starting from 0
            harness.setProcessingTime(660_000L);
            harness.processElement(makeEvent("4", "2026-12-08", "org/a", "WatchEvent", "ENGAGEMENT", 3.0, false, 80L), 660_000L);
            harness.setProcessingTime(900_000L);
            List<DailyRepoMetric> out3 = harness.extractOutputValues();
            assertEquals(3, out3.size());
            assertEquals("2026-12-08", out3.get(2).getStatDate());
            assertEquals(3.0, out3.get(2).getTotalHeatScore());
            assertEquals(1L, out3.get(2).getTotalEvents());
        }
    }

    @Test
    void testDailyTopNRankSortingAndDayIsolation() throws Exception {
        DailyTopNRankProcessFunction fn = new DailyTopNRankProcessFunction(2, 100L, "UTC");
        KeyedProcessOperator<String, DailyRepoMetric, DailyRepoMetric> operator = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, DailyRepoMetric, DailyRepoMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             operator,
                             DailyRepoMetric::getStatDate,
                             Types.STRING)) {
            harness.open();

            DailyRepoMetric m1 = new DailyRepoMetric();
            m1.setStatDate("2026-12-07");
            m1.setDt("2026-12-07");
            m1.setRepoName("org/alpha");
            m1.setTotalHeatScore(10.0);
            m1.setStarEvents(2);
            m1.setTotalEvents(4);

            DailyRepoMetric m2 = new DailyRepoMetric();
            m2.setStatDate("2026-12-07");
            m2.setDt("2026-12-07");
            m2.setRepoName("org/beta");
            m2.setTotalHeatScore(25.0);
            m2.setStarEvents(5);
            m2.setTotalEvents(7);

            DailyRepoMetric m3 = new DailyRepoMetric();
            m3.setStatDate("2026-12-07");
            m3.setDt("2026-12-07");
            m3.setRepoName("org/gamma");
            m3.setTotalHeatScore(5.0);
            m3.setStarEvents(1);
            m3.setTotalEvents(2);

            // Day 2 repo should be completely isolated from Day 1
            DailyRepoMetric nextDay = new DailyRepoMetric();
            nextDay.setStatDate("2026-12-08");
            nextDay.setDt("2026-12-08");
            nextDay.setRepoName("org/delta");
            nextDay.setTotalHeatScore(3.0);
            nextDay.setStarEvents(1);
            nextDay.setTotalEvents(1);

            harness.setProcessingTime(1000L);
            harness.processElement(m1, 1000L);
            harness.processElement(m2, 1010L);
            harness.processElement(m3, 1020L);
            harness.processElement(nextDay, 1030L);

            harness.setProcessingTime(1200L);
            List<DailyRepoMetric> ranked = harness.extractOutputValues();
            // Top 2 for 2026-12-07 + 1 for 2026-12-08 = 3 records
            assertEquals(3, ranked.size());

            List<DailyRepoMetric> day1 = ranked.stream()
                    .filter(r -> "2026-12-07".equals(r.getStatDate()))
                    .toList();
            assertEquals(2, day1.size());
            assertEquals(1, day1.get(0).getRank());
            assertEquals("org/beta", day1.get(0).getRepoName());
            assertEquals(2, day1.get(1).getRank());
            assertEquals("org/alpha", day1.get(1).getRepoName());

            List<DailyRepoMetric> day2 = ranked.stream()
                    .filter(r -> "2026-12-08".equals(r.getStatDate()))
                    .toList();
            assertEquals(1, day2.size());
            assertEquals(1, day2.get(0).getRank());
            assertEquals("org/delta", day2.get(0).getRepoName());
        }
    }

    @Test
    void testDailyOverviewStatsAndMidnightReset() throws Exception {
        DailyOverviewProcessFunction fn = new DailyOverviewProcessFunction(5, "UTC");
        KeyedProcessOperator<String, CleanedGitHubEvent, DailyOverviewMetric> operator = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, CleanedGitHubEvent, DailyOverviewMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             operator,
                             CleanedGitHubEvent::getDt,
                             Types.STRING)) {
            harness.open();

            harness.setProcessingTime(60_000L);
            harness.processElement(makeEvent("1", "2026-12-07", "org/a", "WatchEvent", "ENGAGEMENT", 3.0, false, 100L), 60_000L);
            harness.processElement(makeEvent("2", "2026-12-07", "org/a", "PushEvent", "CODE", 1.5, true, 300L), 70_000L);
            harness.processElement(makeEvent("3", "2026-12-07", "org/b", "ReleaseEvent", "RELEASE", 3.5, false, 200L), 80_000L);

            harness.setProcessingTime(300_000L);
            List<DailyOverviewMetric> out = harness.extractOutputValues();
            assertEquals(1, out.size());
            DailyOverviewMetric ov = out.get(0);
            assertEquals("2026-12-07", ov.getStatDate());
            assertEquals(3L, ov.getTotalEvents());
            assertEquals(2L, ov.getHumanEvents());
            assertEquals(1L, ov.getBotEvents());
            assertEquals(2L, ov.getActiveRepoCount());
            assertEquals(8.0, ov.getTotalHeatScore());
            assertEquals(200.0, ov.getAvgIngestLatencyMs());
        }
    }
}
