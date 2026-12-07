package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.DailyRepoMetric;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.ZoneId;

/**
 * Stage-1 real-time repository accumulator keyed by `dt|repoName`.
 * Because `dt` is derived from event time in the configured timezone, each day (00:00)
 * starts a fresh state key automatically and emits updates every `updateIntervalMin` minutes.
 */
public class DailyRepoStatsProcessFunction extends KeyedProcessFunction<String, CleanedGitHubEvent, DailyRepoMetric> {

    private static final long serialVersionUID = 1L;

    private final long updateIntervalMs;
    private final String partitionTimezone;
    private final boolean botFiltered;

    private transient ValueState<DailyRepoMetric> metricState;
    private transient ValueState<Long> nextTimerState;
    private transient ZoneId zoneId;

    public DailyRepoStatsProcessFunction(int updateIntervalMin, String partitionTimezone) {
        this(updateIntervalMin, partitionTimezone, true);
    }

    public DailyRepoStatsProcessFunction(int updateIntervalMin, String partitionTimezone, boolean botFiltered) {
        this.updateIntervalMs = Math.max(1, updateIntervalMin) * 60_000L;
        this.partitionTimezone = partitionTimezone;
        this.botFiltered = botFiltered;
    }

    @Override
    public void open(OpenContext openContext) {
        this.zoneId = ZoneId.of(partitionTimezone);

        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofHours(36))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<DailyRepoMetric> metricDesc =
                new ValueStateDescriptor<>("daily-repo-metric", DailyRepoMetric.class);
        metricDesc.enableTimeToLive(ttlConfig);
        this.metricState = getRuntimeContext().getState(metricDesc);

        ValueStateDescriptor<Long> timerDesc =
                new ValueStateDescriptor<>("daily-repo-next-timer", Types.LONG);
        timerDesc.enableTimeToLive(ttlConfig);
        this.nextTimerState = getRuntimeContext().getState(timerDesc);
    }

    @Override
    public void processElement(CleanedGitHubEvent event, Context ctx, Collector<DailyRepoMetric> out) throws Exception {
        DailyRepoMetric metric = metricState.value();
        if (metric == null) {
            metric = new DailyRepoMetric();
            metric.setStatDate(event.getDt());
            metric.setBotFiltered(botFiltered);
            metric.setDt(event.getDt());
            metric.setRepoId(event.getRepoId());
            metric.setRepoName(event.getRepoName());
            metric.setRepoOwner(event.getRepoOwner());
            metric.setRepoShortName(event.getRepoShortName());
            metric.setRepoUrl(event.getRepoUrl());
            metric.setLanguage("Unknown");
        }
        if (event.getLanguage() != null
                && !event.getLanguage().isBlank()
                && !"Unknown".equalsIgnoreCase(event.getLanguage())) {
            metric.setLanguage(event.getLanguage());
        }

        metric.setTotalEvents(metric.getTotalEvents() + 1L);
        metric.setTotalHeatScore(DataCleaningUtils.round2(metric.getTotalHeatScore() + event.getHeatWeight()));

        String type = event.getEventType();
        if ("WatchEvent".equals(type)) {
            metric.setStarEvents(metric.getStarEvents() + 1L);
        } else if ("ForkEvent".equals(type)) {
            metric.setForkEvents(metric.getForkEvents() + 1L);
        } else if ("PullRequestEvent".equals(type)) {
            metric.setPrEvents(metric.getPrEvents() + 1L);
        } else if ("IssuesEvent".equals(type)) {
            metric.setIssueEvents(metric.getIssueEvents() + 1L);
        } else if ("PushEvent".equals(type)) {
            metric.setPushEvents(metric.getPushEvents() + 1L);
            metric.setTotalCommits(metric.getTotalCommits() + Math.max(0, event.getCommitCount()));
        } else if ("ReleaseEvent".equals(type)) {
            metric.setReleaseEvents(metric.getReleaseEvents() + 1L);
        }

        metricState.update(metric);

        if (nextTimerState.value() == null) {
            long now = ctx.timerService().currentProcessingTime();
            long fireTs = ((now / updateIntervalMs) + 1L) * updateIntervalMs;
            ctx.timerService().registerProcessingTimeTimer(fireTs);
            nextTimerState.update(fireTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DailyRepoMetric> out) throws Exception {
        nextTimerState.clear();
        DailyRepoMetric metric = metricState.value();
        if (metric == null) {
            return;
        }
        metric.setUpdatedTsMs(timestamp);
        metric.setUpdatedAt(DataCleaningUtils.formatUtcIso(timestamp));
        metric.setHr(DataCleaningUtils.computePartitionHr(timestamp, zoneId));
        out.collect(metric);
    }
}
