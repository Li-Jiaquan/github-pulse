package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.CleanedGitHubRepo;
import com.github.hotlist.flink.model.DailyLanguageMetric;
import com.github.hotlist.flink.model.DailyRisingRepoMetric;
import com.github.hotlist.flink.model.DailyTopicMetric;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Computes daily Rising Repos (`stars_per_day` Top N), Language Ecosystem distribution,
 * and Hot Topic Tags from the `github-hot-repos` stream, keyed by `dt`.
 */
public class DailyRepoEcosystemProcessFunction
        extends KeyedProcessFunction<String, CleanedGitHubRepo, DailyRisingRepoMetric> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DailyLanguageMetric> LANGUAGE_STATS_TAG =
            new OutputTag<>("daily-language-stats") {};
    public static final OutputTag<DailyTopicMetric> TOPIC_STATS_TAG =
            new OutputTag<>("daily-topic-stats") {};

    private final int risingTopN;
    private final int topicTopN;
    private final long graceDelayMs;
    private final String partitionTimezone;

    private transient MapState<String, CleanedGitHubRepo> dailyReposState;
    private transient ValueState<Long> nextTimerState;
    private transient ZoneId zoneId;

    public DailyRepoEcosystemProcessFunction(int risingTopN, int topicTopN, String partitionTimezone) {
        this(risingTopN, topicTopN, 3000L, partitionTimezone);
    }

    public DailyRepoEcosystemProcessFunction(
            int risingTopN,
            int topicTopN,
            long graceDelayMs,
            String partitionTimezone) {
        this.risingTopN = Math.max(1, risingTopN);
        this.topicTopN = Math.max(1, topicTopN);
        this.graceDelayMs = Math.max(10L, graceDelayMs);
        this.partitionTimezone = partitionTimezone;
    }

    @Override
    public void open(OpenContext openContext) {
        this.zoneId = ZoneId.of(partitionTimezone);

        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofHours(36))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        MapStateDescriptor<String, CleanedGitHubRepo> reposDesc =
                new MapStateDescriptor<>("daily-ecosystem-repos", Types.STRING, Types.POJO(CleanedGitHubRepo.class));
        reposDesc.enableTimeToLive(ttlConfig);
        this.dailyReposState = getRuntimeContext().getMapState(reposDesc);

        ValueStateDescriptor<Long> timerDesc =
                new ValueStateDescriptor<>("daily-ecosystem-timer", Types.LONG);
        timerDesc.enableTimeToLive(ttlConfig);
        this.nextTimerState = getRuntimeContext().getState(timerDesc);
    }

    @Override
    public void processElement(CleanedGitHubRepo repo, Context ctx, Collector<DailyRisingRepoMetric> out) throws Exception {
        CleanedGitHubRepo existing = dailyReposState.get(repo.getRepoName());
        if (existing == null || repo.getCollectedTsMs() >= existing.getCollectedTsMs()) {
            dailyReposState.put(repo.getRepoName(), repo);
        }

        if (nextTimerState.value() == null) {
            long fireTs = ctx.timerService().currentProcessingTime() + graceDelayMs;
            ctx.timerService().registerProcessingTimeTimer(fireTs);
            nextTimerState.update(fireTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DailyRisingRepoMetric> out) throws Exception {
        nextTimerState.clear();

        List<CleanedGitHubRepo> repos = new ArrayList<>();
        for (CleanedGitHubRepo r : dailyReposState.values()) {
            repos.add(r);
        }
        if (repos.isEmpty()) {
            return;
        }

        String statDate = ctx.getCurrentKey();
        String updatedAt = DataCleaningUtils.formatUtcIso(timestamp);
        String hr = DataCleaningUtils.computePartitionHr(timestamp, zoneId);

        // 1. Rising Repos Top N by stars_per_day
        List<CleanedGitHubRepo> sortedRising = new ArrayList<>(repos);
        sortedRising.sort(Comparator
                .comparingDouble(CleanedGitHubRepo::getStarsPerDay).reversed()
                .thenComparing(Comparator.comparingLong(CleanedGitHubRepo::getStargazersCount).reversed())
                .thenComparing(CleanedGitHubRepo::getRepoName, Comparator.nullsLast(String::compareTo)));

        int risingLimit = Math.min(risingTopN, sortedRising.size());
        for (int i = 0; i < risingLimit; i++) {
            CleanedGitHubRepo src = sortedRising.get(i);
            DailyRisingRepoMetric m = new DailyRisingRepoMetric();
            m.setStatDate(statDate);
            m.setRank(i + 1);
            m.setRepoId(src.getRepoId());
            m.setRepoName(src.getRepoName());
            m.setRepoUrl(src.getHtmlUrl());
            m.setLanguage(src.getLanguage());
            m.setDescription(src.getDescription());
            m.setStargazersCount(src.getStargazersCount());
            m.setForksCount(src.getForksCount());
            m.setForkToStarRatio(src.getForkToStarRatio());
            m.setRepoAgeDays(src.getRepoAgeDays());
            m.setStarsPerDay(src.getStarsPerDay());
            m.setUpdatedAt(updatedAt);
            m.setUpdatedTsMs(timestamp);
            m.setDt(statDate);
            m.setHr(hr);
            out.collect(m);
        }

        // 2. Language Ecosystem Distribution
        Map<String, long[]> langAgg = new HashMap<>();
        Map<String, Double> langStarsPerDaySum = new HashMap<>();
        for (CleanedGitHubRepo r : repos) {
            String lang = (r.getLanguage() == null || r.getLanguage().isBlank()) ? "Unknown" : r.getLanguage();
            long[] counts = langAgg.computeIfAbsent(lang, k -> new long[3]);
            counts[0] += 1L;
            counts[1] += r.getStargazersCount();
            counts[2] += r.getForksCount();
            langStarsPerDaySum.merge(lang, r.getStarsPerDay(), Double::sum);
        }

        List<DailyLanguageMetric> langList = new ArrayList<>();
        for (Map.Entry<String, long[]> entry : langAgg.entrySet()) {
            String lang = entry.getKey();
            long[] c = entry.getValue();
            DailyLanguageMetric lm = new DailyLanguageMetric();
            lm.setStatDate(statDate);
            lm.setLanguage(lang);
            lm.setRepoCount(c[0]);
            lm.setTotalStars(c[1]);
            lm.setTotalForks(c[2]);
            lm.setAvgStarsPerDay(DataCleaningUtils.round2(langStarsPerDaySum.get(lang) / c[0]));
            lm.setUpdatedAt(updatedAt);
            lm.setUpdatedTsMs(timestamp);
            lm.setDt(statDate);
            lm.setHr(hr);
            langList.add(lm);
        }
        langList.sort(Comparator
                .comparingLong(DailyLanguageMetric::getTotalStars).reversed()
                .thenComparing(Comparator.comparingLong(DailyLanguageMetric::getRepoCount).reversed())
                .thenComparing(DailyLanguageMetric::getLanguage));

        for (int i = 0; i < langList.size(); i++) {
            DailyLanguageMetric lm = langList.get(i);
            lm.setRank(i + 1);
            ctx.output(LANGUAGE_STATS_TAG, lm);
        }

        // 3. Hot Topic Tags Top N
        Map<String, long[]> topicAgg = new HashMap<>();
        for (CleanedGitHubRepo r : repos) {
            String csv = r.getTopicsCsv();
            if (csv == null || csv.isBlank()) {
                continue;
            }
            String[] parts = csv.split(",");
            for (String rawTopic : parts) {
                String topic = rawTopic.trim();
                if (topic.isEmpty()) {
                    continue;
                }
                long[] counts = topicAgg.computeIfAbsent(topic, k -> new long[2]);
                counts[0] += 1L;
                counts[1] += r.getStargazersCount();
            }
        }

        List<DailyTopicMetric> topicList = new ArrayList<>();
        for (Map.Entry<String, long[]> entry : topicAgg.entrySet()) {
            long[] c = entry.getValue();
            DailyTopicMetric tm = new DailyTopicMetric();
            tm.setStatDate(statDate);
            tm.setTopic(entry.getKey());
            tm.setRepoCount(c[0]);
            tm.setTotalStars(c[1]);
            tm.setUpdatedAt(updatedAt);
            tm.setUpdatedTsMs(timestamp);
            tm.setDt(statDate);
            tm.setHr(hr);
            topicList.add(tm);
        }
        topicList.sort(Comparator
                .comparingLong(DailyTopicMetric::getRepoCount).reversed()
                .thenComparing(Comparator.comparingLong(DailyTopicMetric::getTotalStars).reversed())
                .thenComparing(DailyTopicMetric::getTopic));

        int topicLimit = Math.min(topicTopN, topicList.size());
        for (int i = 0; i < topicLimit; i++) {
            DailyTopicMetric tm = topicList.get(i);
            tm.setRank(i + 1);
            ctx.output(TOPIC_STATS_TAG, tm);
        }
    }
}
