package com.github.hotlist.spark.model;

import com.github.hotlist.spark.config.SparkJobConfig;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PeriodRangeTest {

    @Test
    void testIsoWeekMonthYearResolution() {
        LocalDate anchor = LocalDate.of(2026, 12, 7); // Monday of 2026-W50
        PeriodRange week = PeriodRange.buildWeekPeriod(anchor, "iso", 50);
        assertEquals("WEEK", week.getPeriodType());
        assertEquals("2026-W50", week.getPeriodKey());
        assertEquals("2026-12-07", week.getStartDate());
        assertEquals("2026-12-13", week.getEndDate());

        PeriodRange rolling = PeriodRange.buildWeekPeriod(anchor, "rolling7", 50);
        assertEquals("2026-12-01~2026-12-07", rolling.getPeriodKey());
        assertEquals("2026-12-01", rolling.getStartDate());
        assertEquals("2026-12-07", rolling.getEndDate());

        PeriodRange month = PeriodRange.buildMonthPeriod(anchor, 50);
        assertEquals("MONTH", month.getPeriodType());
        assertEquals("2026-12", month.getPeriodKey());
        assertEquals("2026-12-01", month.getStartDate());
        assertEquals("2026-12-31", month.getEndDate());

        PeriodRange year = PeriodRange.buildYearPeriod(anchor, 100);
        assertEquals("YEAR", year.getPeriodType());
        assertEquals("2026", year.getPeriodKey());
        assertEquals("2026-01-01", year.getStartDate());
        assertEquals("2026-12-31", year.getEndDate());
    }

    @Test
    void testIsoWeekYearBoundary() {
        // 2026-01-01 is Thursday of 2026-W01; 2026-12-31 is Thursday of 2026-W53
        PeriodRange jan1 = PeriodRange.buildWeekPeriod(LocalDate.of(2026, 1, 1), "iso", 50);
        assertEquals("2026-W01", jan1.getPeriodKey());
        assertEquals("2025-12-29", jan1.getStartDate());
        assertEquals("2026-01-04", jan1.getEndDate());
    }

    @Test
    void testResolvePeriodsAll() throws Exception {
        SparkJobConfig cfg = SparkJobConfig.fromArgs(new String[]{
                "--period", "all",
                "--anchor-date", "2026-12-07"
        });
        List<PeriodRange> periods = PeriodRange.resolvePeriods(cfg);
        assertEquals(3, periods.size());
        assertEquals("WEEK", periods.get(0).getPeriodType());
        assertEquals("MONTH", periods.get(1).getPeriodType());
        assertEquals("YEAR", periods.get(2).getPeriodType());
    }
}
