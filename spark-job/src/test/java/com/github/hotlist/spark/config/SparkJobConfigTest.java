package com.github.hotlist.spark.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class SparkJobConfigTest {

    @Test
    void testPropertiesAndCliOverride(@TempDir Path tempDir) throws Exception {
        Path props = tempDir.resolve("spark.properties");
        Files.writeString(props, """
                period=month
                anchor-date=2026-12-07
                input-dwd-path=hdfs://192.0.2.10:8020/data/github/dwd/
                top-n=30
                """);

        SparkJobConfig cfg = SparkJobConfig.fromArgs(new String[]{
                "--config", props.toString(),
                "--period", "all",
                "--output-format", "json",
                "--mysql-url", "jdbc:mysql://192.0.2.10:3306/github_hotlist"
        });

        assertEquals("all", cfg.getPeriod());
        assertEquals("2026-12-07", cfg.getAnchorDate());
        assertEquals("hdfs://192.0.2.10:8020/data/github/dwd", cfg.getInputDwdPath());
        assertEquals("hdfs://192.0.2.10:8020/data/github/dws", cfg.getDwsPath());
        assertTrue(cfg.isUseDws());
        assertEquals(30, cfg.getTopN());
        assertEquals("json", cfg.getOutputFormat());
        assertEquals("jdbc:mysql://192.0.2.10:3306/github_hotlist", cfg.getMysqlUrl());
    }

    @Test
    void testInvalidPeriodThrows() {
        assertThrows(IllegalArgumentException.class,
                () -> SparkJobConfig.fromArgs(new String[]{"--period", "quarter"}));
        assertThrows(IllegalArgumentException.class,
                () -> SparkJobConfig.fromArgs(new String[]{"--week-mode", "custom"}));
    }
}
