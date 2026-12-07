package com.github.hotlist.spark.lifecycle;

import com.github.hotlist.spark.config.MaintenanceConfig;
import org.junit.jupiter.api.Test;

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
        // Past partition .inprogress untouched for >= 1h IS an orphan
        assertTrue(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", LocalDate.of(2026, 12, 7), anchor, twoHoursAgo, nowMs, 24));
        // Past partition .inprogress touched 5 min ago is NOT yet deleted (unless orphanHours=0)
        assertFalse(HdfsLifecycleHelper.isOrphanInprogress(
                ".part-abc.inprogress.123", LocalDate.of(2026, 12, 7), anchor, fiveMinutesAgo, nowMs, 24));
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
        assertTrue(cfg.isCompactDwd());
        assertTrue(cfg.isBuildDws());
    }
}
