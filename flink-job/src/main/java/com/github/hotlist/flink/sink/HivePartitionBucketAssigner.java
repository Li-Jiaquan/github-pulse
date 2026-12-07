package com.github.hotlist.flink.sink;

import com.github.hotlist.flink.model.PartitionedRecord;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;

/**
 * Routes each record to Hive-compatible partition directory `dt=YYYY-MM-DD/hr=HH`.
 */
public class HivePartitionBucketAssigner<T extends PartitionedRecord> implements BucketAssigner<T, String> {

    private static final long serialVersionUID = 1L;

    @Override
    public String getBucketId(T element, Context context) {
        String dt = (element.getDt() == null || element.getDt().isBlank()) ? "unknown" : element.getDt();
        String hr = (element.getHr() == null || element.getHr().isBlank()) ? "00" : element.getHr();
        return "dt=" + dt + "/hr=" + hr;
    }

    @Override
    public SimpleVersionedSerializer<String> getSerializer() {
        return SimpleVersionedStringSerializer.INSTANCE;
    }
}
