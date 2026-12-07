package com.github.hotlist.flink.sink;

import com.github.hotlist.flink.config.JobConfig;
import com.github.hotlist.flink.model.PartitionedRecord;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;

import java.time.Duration;

/**
 * Factory for HDFS/local {@link FileSink} instances with Hive dt/hr partitioning.
 */
public final class OutputSinkFactory {

    private OutputSinkFactory() {}

    public static <T extends PartitionedRecord> FileSink<T> createPartitionedSink(
            JobConfig config,
            String tableSubDir) {

        String baseUri = config.getOutputPath() + "/" + tableSubDir;
        String suffix = "tsv".equalsIgnoreCase(config.getOutputFormat()) ? ".tsv" : ".jsonl";

        DefaultRollingPolicy<T, String> rollingPolicy = DefaultRollingPolicy.builder()
                .withRolloverInterval(Duration.ofSeconds(config.getRollIntervalSec()))
                .withInactivityInterval(Duration.ofSeconds(config.getInactivityIntervalSec()))
                .withMaxPartSize(MemorySize.ofMebiBytes(config.getMaxPartSizeMb()))
                .build();

        OutputFileConfig fileConfig = OutputFileConfig.builder()
                .withPartPrefix("part")
                .withPartSuffix(suffix)
                .build();

        return FileSink
                .forRowFormat(new Path(baseUri), new RecordLineEncoder<T>(config.getOutputFormat()))
                .withBucketAssigner(new HivePartitionBucketAssigner<>())
                .withRollingPolicy(rollingPolicy)
                .withOutputFileConfig(fileConfig)
                .build();
    }
}
