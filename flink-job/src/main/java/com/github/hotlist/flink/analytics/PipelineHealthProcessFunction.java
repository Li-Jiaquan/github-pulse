package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.PipelineHealthMetric;
import com.github.hotlist.flink.model.PipelineSignal;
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
 * Aggregates Flink pipeline quality & health telemetry (current partition, dedup hit rate, dirty count)
 * keyed by `dt` and emits every `updateIntervalMin` minutes.
 */
public class PipelineHealthProcessFunction extends KeyedProcessFunction<String, PipelineSignal, PipelineHealthMetric> {

    private static final long serialVersionUID = 1L;

    private final long updateIntervalMs;
    private final String partitionTimezone;

    private transient ValueState<PipelineHealthMetric> healthState;
    private transient ValueState<String> latestHrState;
    private transient ValueState<Long> nextTimerState;
    private transient ZoneId zoneId;

    public PipelineHealthProcessFunction(int updateIntervalMin, String partitionTimezone) {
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

        ValueStateDescriptor<PipelineHealthMetric> healthDesc =
                new ValueStateDescriptor<>("pipeline-health-metric", PipelineHealthMetric.class);
        healthDesc.enableTimeToLive(ttlConfig);
        this.healthState = getRuntimeContext().getState(healthDesc);

        ValueStateDescriptor<String> hrDesc =
                new ValueStateDescriptor<>("pipeline-health-latest-hr", Types.STRING);
        hrDesc.enableTimeToLive(ttlConfig);
        this.latestHrState = getRuntimeContext().getState(hrDesc);

        ValueStateDescriptor<Long> timerDesc =
                new ValueStateDescriptor<>("pipeline-health-timer", Types.LONG);
        timerDesc.enableTimeToLive(ttlConfig);
        this.nextTimerState = getRuntimeContext().getState(timerDesc);
    }

    @Override
    public void processElement(PipelineSignal signal, Context ctx, Collector<PipelineHealthMetric> out) throws Exception {
        String dt = signal.getDt() == null ? "unknown" : signal.getDt();
        String hr = signal.getHr() == null ? "00" : signal.getHr();

        PipelineHealthMetric metric = healthState.value();
        if (metric == null) {
            metric = new PipelineHealthMetric();
            metric.setStatDate(dt);
            metric.setDt(dt);
        }

        if ("DIRTY".equals(signal.getSignalType())) {
            metric.setDirtyRecordCount(metric.getDirtyRecordCount() + 1L);
        } else {
            metric.setEventsReceived(metric.getEventsReceived() + 1L);
            if ("PASSED".equals(signal.getSignalType())) {
                metric.setEventsPassed(metric.getEventsPassed() + 1L);
            } else if ("DUPLICATE".equals(signal.getSignalType())) {
                metric.setEventsDuplicateDropped(metric.getEventsDuplicateDropped() + 1L);
            }
            long received = metric.getEventsReceived();
            if (received > 0) {
                metric.setDedupHitRatePct(DataCleaningUtils.round2((double) metric.getEventsPassed() * 100.0 / received));
            }
        }

        latestHrState.update(hr);
        metric.setCurrentPartition("dt=" + dt + " / hr=" + hr);
        healthState.update(metric);

        if (nextTimerState.value() == null) {
            long now = ctx.timerService().currentProcessingTime();
            long fireTs = ((now / updateIntervalMs) + 1L) * updateIntervalMs;
            ctx.timerService().registerProcessingTimeTimer(fireTs);
            nextTimerState.update(fireTs);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<PipelineHealthMetric> out) throws Exception {
        nextTimerState.clear();
        PipelineHealthMetric metric = healthState.value();
        if (metric == null) {
            return;
        }
        String hr = latestHrState.value() == null ? DataCleaningUtils.computePartitionHr(timestamp, zoneId) : latestHrState.value();
        metric.setUpdatedTsMs(timestamp);
        metric.setUpdatedAt(DataCleaningUtils.formatUtcIso(timestamp));
        metric.setHr(hr);
        out.collect(metric);
    }
}
