package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.DailyRepoMetric;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Stage-2 daily Top-N leaderboard ranker keyed by `statDate` (`dt`).
 * Maintains the full day's active repos in MapState (36h TTL) and emits sorted Top-N
 * rankings shortly after each 5-minute batch from Stage-1 arrives.
 */
public class DailyTopNRankProcessFunction extends KeyedProcessFunction<String, DailyRepoMetric, DailyRepoMetric> {

    private static final long serialVersionUID = 1L;

    private static final Comparator<DailyRepoMetric> RANK_COMPARATOR = Comparator
            .comparingDouble(DailyRepoMetric::getTotalHeatScore).reversed()
            .thenComparing(Comparator.comparingLong(DailyRepoMetric::getStarEvents).reversed())
            .thenComparing(Comparator.comparingLong(DailyRepoMetric::getTotalEvents).reversed())
            .thenComparing(DailyRepoMetric::getRepoName, Comparator.nullsLast(String::compareTo));

    private final int topN;
    private final long graceDelayMs;
    private final String partitionTimezone;

    private transient MapState<String, DailyRepoMetric> dailyReposState;
    private transient ValueState<Long> nextRankTimerState;
    private transient ZoneId zoneId;

    public DailyTopNRankProcessFunction(int topN, String partitionTimezone) {
        this(topN, 3000L, partitionTimezone);
    }

    public DailyTopNRankProcessFunction(int topN, long graceDelayMs, String partitionTimezone) {
        this.topN = Math.max(1, topN);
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

        MapStateDescriptor<String, DailyRepoMetric> reposDesc =
                new MapStateDescriptor<>("daily-repos-map", Types.STRING, Types.POJO(DailyRepoMetric.class));
        reposDesc.enableTimeToLive(ttlConfig);
        this.dailyReposState = getRuntimeContext().getMapState(reposDesc);

        ValueStateDescriptor<Long> timerDesc =
                new ValueStateDescriptor<>("daily-rank-next-timer", Types.LONG);
        timerDesc.enableTimeToLive(ttlConfig);
        this.nextRankTimerState = getRuntimeContext().getState(timerDesc);
    }

    @Override
    public void processElement(DailyRepoMetric metric, Context ctx, Collector<DailyRepoMetric> out) throws Exception {
        dailyReposState.put(metric.getRepoName(), metric);

        if (nextRankTimerState.value() == null) {
            long fireTs = ctx.timerService().currentProcessingTime() + graceDelayMs;
            ctx.timerService().registerProcessingTimeTimer(fireTs);
            nextRankTimerState.update(fireTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DailyRepoMetric> out) throws Exception {
        nextRankTimerState.clear();

        List<DailyRepoMetric> candidates = new ArrayList<>();
        for (DailyRepoMetric item : dailyReposState.values()) {
            candidates.add(item);
        }
        if (candidates.isEmpty()) {
            return;
        }

        candidates.sort(RANK_COMPARATOR);
        String updatedAt = DataCleaningUtils.formatUtcIso(timestamp);
        String hr = DataCleaningUtils.computePartitionHr(timestamp, zoneId);

        int limit = Math.min(topN, candidates.size());
        for (int i = 0; i < limit; i++) {
            out.collect(candidates.get(i).copyWithRank(i + 1, timestamp, updatedAt, hr));
        }
    }
}
