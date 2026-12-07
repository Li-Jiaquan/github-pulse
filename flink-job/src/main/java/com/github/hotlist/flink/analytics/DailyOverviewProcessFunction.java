package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.DailyOverviewMetric;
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
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * Real-time daily platform overview accumulator keyed by `dt` (resets at 00:00 each day).
 */
public class DailyOverviewProcessFunction extends KeyedProcessFunction<String, CleanedGitHubEvent, DailyOverviewMetric> {

    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter BUCKET_TIME_FMT = DateTimeFormatter.ofPattern("HH:mm");

    private final long updateIntervalMs;
    private final String partitionTimezone;

    private transient ValueState<DailyOverviewMetric> overviewState;
    private transient ValueState<Long> latencySumState;
    private transient MapState<String, Boolean> activeReposState;
    private transient ValueState<Long> nextTimerState;
    private transient ZoneId zoneId;

    public DailyOverviewProcessFunction(int updateIntervalMin, String partitionTimezone) {
        this.updateIntervalMs = Math.max(1, updateIntervalMin) * 60_000L;
        this.partitionTimezone = partitionTimezone;
    }

    @Override
    public void open(OpenContext openContext) {
        this.zoneId = ZoneId.of(partitionTimezone);

        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofHours(36))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<DailyOverviewMetric> overviewDesc =
                new ValueStateDescriptor<>("daily-overview-metric", DailyOverviewMetric.class);
        overviewDesc.enableTimeToLive(ttlConfig);
        this.overviewState = getRuntimeContext().getState(overviewDesc);

        ValueStateDescriptor<Long> latencyDesc =
                new ValueStateDescriptor<>("daily-overview-latency-sum", Types.LONG);
        latencyDesc.enableTimeToLive(ttlConfig);
        this.latencySumState = getRuntimeContext().getState(latencyDesc);

        MapStateDescriptor<String, Boolean> reposDesc =
                new MapStateDescriptor<>("daily-overview-active-repos", Types.STRING, Types.BOOLEAN);
        reposDesc.enableTimeToLive(ttlConfig);
        this.activeReposState = getRuntimeContext().getMapState(reposDesc);

        ValueStateDescriptor<Long> timerDesc =
                new ValueStateDescriptor<>("daily-overview-next-timer", Types.LONG);
        timerDesc.enableTimeToLive(ttlConfig);
        this.nextTimerState = getRuntimeContext().getState(timerDesc);
    }

    @Override
    public void processElement(CleanedGitHubEvent event, Context ctx, Collector<DailyOverviewMetric> out) throws Exception {
        DailyOverviewMetric overview = overviewState.value();
        if (overview == null) {
            overview = new DailyOverviewMetric();
            overview.setStatDate(event.getDt());
            overview.setDt(event.getDt());
        }

        overview.setTotalEvents(overview.getTotalEvents() + 1L);
        if (event.isBot()) {
            overview.setBotEvents(overview.getBotEvents() + 1L);
        } else {
            overview.setHumanEvents(overview.getHumanEvents() + 1L);
        }

        if ("WatchEvent".equals(event.getEventType())) {
            overview.setStarEvents(overview.getStarEvents() + 1L);
        } else if ("ForkEvent".equals(event.getEventType())) {
            overview.setForkEvents(overview.getForkEvents() + 1L);
        }

        switch (event.getEventCategory()) {
            case "ENGAGEMENT" -> overview.setEngagementEvents(overview.getEngagementEvents() + 1L);
            case "CODE" -> overview.setCodeEvents(overview.getCodeEvents() + 1L);
            case "COLLABORATION" -> overview.setCollaborationEvents(overview.getCollaborationEvents() + 1L);
            case "RELEASE" -> overview.setReleaseEvents(overview.getReleaseEvents() + 1L);
            default -> overview.setOtherEvents(overview.getOtherEvents() + 1L);
        }

        overview.setTotalHeatScore(DataCleaningUtils.round2(overview.getTotalHeatScore() + event.getHeatWeight()));

        if (event.getRepoName() != null && !activeReposState.contains(event.getRepoName())) {
            activeReposState.put(event.getRepoName(), Boolean.TRUE);
            overview.setActiveRepoCount(overview.getActiveRepoCount() + 1L);
        }

        long prevLatency = latencySumState.value() == null ? 0L : latencySumState.value();
        long newLatency = prevLatency + Math.max(0L, event.getIngestLatencyMs());
        latencySumState.update(newLatency);
        overview.setAvgIngestLatencyMs(DataCleaningUtils.round2((double) newLatency / overview.getTotalEvents()));

        overviewState.update(overview);

        if (nextTimerState.value() == null) {
            long now = ctx.timerService().currentProcessingTime();
            long fireTs = ((now / updateIntervalMs) + 1L) * updateIntervalMs;
            ctx.timerService().registerProcessingTimeTimer(fireTs);
            nextTimerState.update(fireTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DailyOverviewMetric> out) throws Exception {
        nextTimerState.clear();
        DailyOverviewMetric overview = overviewState.value();
        if (overview == null) {
            return;
        }
        overview.setUpdatedTsMs(timestamp);
        overview.setUpdatedAt(DataCleaningUtils.formatUtcIso(timestamp));
        overview.setHr(DataCleaningUtils.computePartitionHr(timestamp, zoneId));
        overview.setBucketTime(BUCKET_TIME_FMT.withZone(zoneId).format(Instant.ofEpochMilli(timestamp)));
        out.collect(overview);
    }
}
