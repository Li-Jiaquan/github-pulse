package com.github.hotlist.flink.cleaner;

import com.github.hotlist.flink.model.PartitionedRecord;
import com.github.hotlist.flink.model.PipelineSignal;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Stateful keyed deduplicator backed by Flink ValueState with configurable TTL.
 * Emits {@link PipelineSignal} telemetry to {@link #DEDUP_SIGNAL_TAG}.
 */
public class KeyedDedupProcessFunction<T> extends KeyedProcessFunction<String, T, T> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<PipelineSignal> DEDUP_SIGNAL_TAG = new OutputTag<>("dedup-signals") {};

    private final int ttlHours;
    private transient ValueState<Boolean> seenState;

    public KeyedDedupProcessFunction(int ttlHours) {
        this.ttlHours = ttlHours;
    }

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofHours(ttlHours))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen-record-flag", Types.BOOLEAN);
        descriptor.enableTimeToLive(ttlConfig);
        this.seenState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(T value, Context ctx, Collector<T> out) throws Exception {
        boolean isNew = seenState.value() == null;
        if (value instanceof PartitionedRecord pr) {
            ctx.output(DEDUP_SIGNAL_TAG, new PipelineSignal(pr.getDt(), pr.getHr(), isNew ? "PASSED" : "DUPLICATE"));
        }
        if (isNew) {
            seenState.update(Boolean.TRUE);
            out.collect(value);
        }
    }
}
