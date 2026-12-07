package com.github.hotlist.flink.source;

import com.github.hotlist.flink.config.JobConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Factory for KafkaSource (cluster mode) and FileSource (offline JSONL debug mode).
 */
public final class InputSourceFactory {

    private InputSourceFactory() {}

    public static DataStreamSource<String> createSource(
            StreamExecutionEnvironment env,
            JobConfig config,
            String topic,
            String sourceName) {

        if ("file".equalsIgnoreCase(config.getSourceMode())) {
            FileSource<String> fileSource = FileSource
                    .forRecordStreamFormat(new TextLineInputFormat("UTF-8"), new Path(config.getInputFile()))
                    .build();
            return env.fromSource(fileSource, WatermarkStrategy.noWatermarks(), sourceName + "-file");
        }

        OffsetsInitializer offsetsInitializer = switch (config.getKafkaStartOffset()) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "committed" -> OffsetsInitializer.committedOffsets();
            default -> OffsetsInitializer.latest();
        };

        KafkaSourceBuilder<String> builder = KafkaSource.<String>builder()
                .setBootstrapServers(config.getKafkaBootstrap())
                .setTopics(topic)
                .setGroupId(config.getKafkaGroupId())
                .setStartingOffsets(offsetsInitializer)
                .setValueOnlyDeserializer(new SimpleStringSchema());

        String protocol = config.getKafkaSecurityProtocol();
        if (!"PLAINTEXT".equalsIgnoreCase(protocol)) {
            builder.setProperty("security.protocol", protocol);
            if (!config.getKafkaSaslMechanism().isBlank()) {
                builder.setProperty("sasl.mechanism", config.getKafkaSaslMechanism());
            }
            if (!config.getKafkaSaslJaasConfig().isBlank()) {
                builder.setProperty("sasl.jaas.config", config.getKafkaSaslJaasConfig());
            }
        }

        return env.fromSource(builder.build(), WatermarkStrategy.noWatermarks(), sourceName + "-kafka");
    }
}
