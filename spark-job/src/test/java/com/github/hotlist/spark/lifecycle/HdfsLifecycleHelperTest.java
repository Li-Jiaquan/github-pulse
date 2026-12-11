package com.github.hotlist.spark.lifecycle;

import com.github.hotlist.spark.config.MaintenanceConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;

import java.time.LocalDate;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class HdfsLifecycleHelperTest {

    @Test
    void testParsePartitionDate() {
        assertEquals(Optional.of(LocalDate.of(2026, 12, 7)), HdfsLifecycleHelper.parsePartitionDate("dt=2026-12-07"));
        assertEquals(Optional.empty(), HdfsLifecycleHelper.parsePartitionDate("hr=10"));
        assertEquals(Optional.empty(), HdfsLifecycleHelper.parsePartitionDate("_compaction_tmp"));
        assertEquals(Optional.empty(), HdfsLifecycleHelper.parsePartitionDate("dt=invalid"));
    }

    @Test
    void testIsExpired() {
        LocalDate anchor = LocalDate.of(2026, 12, 8);
        assertTrue(HdfsLifecycleHelper.isExpired(LocalDate.of(2026, 11, 2), anchor, 35));
        assertFalse(HdfsLifecycleHelper.isExpired(LocalDate.of(2026, 11, 3), anchor, 35));
        assertFalse(HdfsLifecycleHelper.isExpired(LocalDate.of(2026, 12, 7), anchor, 35));
        // retentionDays <= 0 means keep forever
        assertFalse(HdfsLifecycleHelper.isExpired(LocalDate.of(2020, 1, 1), anchor, 0));
    }

    @Test
    void testIsOrphanInprogressSafetyGuard() {
        LocalDate anchor = LocalDate.of(2026, 12, 8);
        long nowMs = 1_800_000_000_000L;
        long twoHoursAgo = nowMs - 2 * 3_600_000L;
        long fiveMinutesAgo = nowMs - 5 * 60_000L;

        // NEVER delete today's .inprogress file even if old
        assertFalse(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", anchor, anchor, twoHoursAgo, nowMs, 24));
        // NEVER delete normal committed files
        assertFalse(HdfsLifecycleHelper.isOrphanInprogress(
                "part-00000.jsonl", LocalDate.of(2026, 12, 7), anchor, twoHoursAgo, nowMs, 24));
        assertFalse(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", anchor.minusDays(1), anchor, twoHoursAgo, nowMs, 24));
        assertTrue(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", anchor.minusDays(1), anchor,
                nowMs - 25 * 3_600_000L, nowMs, 24));
        assertFalse(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", LocalDate.of(2026, 12, 7), anchor, fiveMinutesAgo, nowMs, 24));
    }

    @Test
    void recoversOnlyCopyOfInterruptedPartitionAndPreservesConflicts(@TempDir java.nio.file.Path temp)
            throws IOException {
        String table = "dwd_github_events";
        var partition = temp.resolve(table).resolve("dt=2026-12-07");
        var backup = temp.resolve("_compaction_tmp").resolve(table).resolve("dt=2026-12-07.bak");
        Files.createDirectories(partition.getParent());
        Files.createDirectories(backup);
        Files.writeString(backup.resolve("part-original.jsonl"), "original");
        // Avoid requiring winutils / Hadoop native binaries for this temporary-directory test.
        try (var fs = new RawLocalFileSystem() {
            @Override
            public FileStatus[] listStatus(Path path) throws IOException {
                try (var entries = Files.list(java.nio.file.Path.of(makeQualified(path).toUri()))) {
                    return entries.map(entry -> new FileStatus(0, Files.isDirectory(entry),
                            1, 0, 0, new Path(path, entry.getFileName().toString()))).toArray(FileStatus[]::new);
                }
            }
        }) {
            fs.initialize(java.net.URI.create("file:///"), new Configuration());
            Path root = new Path(temp.toUri());
            HdfsLifecycleHelper.recoverCompactionBackups(fs, root, table, true);
            assertTrue(Files.exists(backup));
            HdfsLifecycleHelper.recoverCompactionBackups(fs, root, table, false);
            assertFalse(Files.exists(backup));
            assertEquals("original", Files.readString(partition.resolve("part-original.jsonl")));

            Files.createDirectories(backup);
            Files.writeString(backup.resolve("part-backup.jsonl"), "backup");
            assertThrows(IOException.class, () ->
                    HdfsLifecycleHelper.recoverCompactionBackups(fs, root, table, false));
            assertEquals("backup", Files.readString(backup.resolve("part-backup.jsonl")));
            assertEquals("original", Files.readString(partition.resolve("part-original.jsonl")));
        }
    }

    @Test
    void testMaintenanceConfigDefaultsAndOverrides() throws Exception {
        MaintenanceConfig cfg = MaintenanceConfig.fromArgs(new String[]{
                "--dwd-path", "hdfs://192.0.2.10:8020/data/github/dwd/",
                "--anchor-date", "2026-12-08",
                "--dwd-retention-days", "30",
                "--dry-run", "true"
        });
        assertEquals("hdfs://192.0.2.10:8020/data/github/dwd", cfg.getDwdPath());
        assertEquals("hdfs://192.0.2.10:8020/data/github/dws", cfg.getDwsPath());
        assertEquals(30, cfg.getDwdRetentionDays());
        assertEquals(14, cfg.getDirtyRetentionDays());
        assertEquals(1095, cfg.getDwsRetentionDays());
        assertTrue(cfg.isDryRun());
        assertFalse(cfg.isCompactDwd());
        assertEquals(0, cfg.getCheckpointRetentionDays());
        assertEquals(0, cfg.getOrphanInprogressHours());
        assertTrue(cfg.isBuildDws());
    }
}
