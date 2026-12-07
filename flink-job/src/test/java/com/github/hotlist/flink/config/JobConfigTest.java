package com.github.hotlist.flink.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class JobConfigTest {

    @Test
    void testPropertiesFileAndCliOverride(@TempDir Path tempDir) throws Exception {
        Path propFile = tempDir.resolve("app.properties");
        Files.writeString(propFile, """
                mode=events
                kafka-bootstrap=192.0.2.10:9092
                output-path=hdfs://192.0.2.10:8020/data/github/dwd/
                parallelism=4
                """);

        JobConfig cfg = JobConfig.fromArgs(new String[]{
                "--config", propFile.toString(),
                "--mode", "all",
                "--output-format", "tsv",
                "--realtime-update-interval-min", "5",
                "--realtime-top-n", "30",
                "--mysql-url", "jdbc:mysql://192.0.2.10:3306/github_hotlist"
        });

        assertEquals("all", cfg.getMode());
        assertEquals("192.0.2.10:9092", cfg.getKafkaBootstrap());
        assertEquals("hdfs://192.0.2.10:8020/data/github/dwd", cfg.getOutputPath());
        assertEquals(4, cfg.getParallelism());
        assertEquals("tsv", cfg.getOutputFormat());
        assertTrue(cfg.isEnableRealtimeStats());
        assertEquals(5, cfg.getRealtimeUpdateIntervalMin());
        assertEquals(30, cfg.getRealtimeTopN());
        assertEquals("jdbc:mysql://192.0.2.10:3306/github_hotlist", cfg.getMysqlUrl());
    }

    @Test
    void testInvalidArgsThrow() {
        assertThrows(IllegalArgumentException.class,
                () -> JobConfig.fromArgs(new String[]{"--mode", "invalid"}));
        assertThrows(IllegalArgumentException.class,
                () -> JobConfig.fromArgs(new String[]{"--source-mode", "file"}));
    }
}
