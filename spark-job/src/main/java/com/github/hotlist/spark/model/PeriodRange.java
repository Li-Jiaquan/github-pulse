package com.github.hotlist.spark.model;

import com.github.hotlist.spark.config.SparkJobConfig;

import java.io.Serializable;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.temporal.TemporalAdjusters;
import java.time.temporal.WeekFields;
import java.util.ArrayList;
import java.util.List;

/**
 * Represents a resolved calendar or rolling period window (`WEEK`, `MONTH`, `YEAR`).
 */
public final class PeriodRange implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String periodType;
    private final String periodKey;
    private final String startDate;
    private final String endDate;
    private final int topN;

    public PeriodRange(String periodType, String periodKey, String startDate, String endDate, int topN) {
        this.periodType = periodType;
        this.periodKey = periodKey;
        this.startDate = startDate;
        this.endDate = endDate;
        this.topN = topN;
    }

    public static List<PeriodRange> resolvePeriods(SparkJobConfig config) {
        LocalDate anchor = LocalDate.parse(config.getAnchorDate());
        List<PeriodRange> periods = new ArrayList<>();
        String target = config.getPeriod();

        if ("all".equals(target) || "week".equals(target)) {
            periods.add(buildWeekPeriod(anchor, config.getWeekMode(), config.getTopN()));
        }
        if ("all".equals(target) || "month".equals(target)) {
            periods.add(buildMonthPeriod(anchor, config.getTopN()));
        }
        if ("all".equals(target) || "year".equals(target)) {
            periods.add(buildYearPeriod(anchor, config.getYearTopN()));
        }
        return periods;
    }

    public static PeriodRange buildWeekPeriod(LocalDate anchor, String weekMode, int topN) {
        if ("rolling7".equalsIgnoreCase(weekMode)) {
            LocalDate start = anchor.minusDays(6);
            String key = start + "~" + anchor;
            return new PeriodRange("WEEK", key, start.toString(), anchor.toString(), topN);
        }
        LocalDate monday = anchor.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
        LocalDate sunday = anchor.with(TemporalAdjusters.nextOrSame(DayOfWeek.SUNDAY));
        int isoYear = anchor.get(WeekFields.ISO.weekBasedYear());
        int isoWeek = anchor.get(WeekFields.ISO.weekOfWeekBasedYear());
        String key = String.format("%04d-W%02d", isoYear, isoWeek);
        return new PeriodRange("WEEK", key, monday.toString(), sunday.toString(), topN);
    }

    public static PeriodRange buildMonthPeriod(LocalDate anchor, int topN) {
        LocalDate start = anchor.withDayOfMonth(1);
        LocalDate end = anchor.withDayOfMonth(anchor.lengthOfMonth());
        String key = String.format("%04d-%02d", anchor.getYear(), anchor.getMonthValue());
        return new PeriodRange("MONTH", key, start.toString(), end.toString(), topN);
    }

    public static PeriodRange buildYearPeriod(LocalDate anchor, int topN) {
        LocalDate start = LocalDate.of(anchor.getYear(), 1, 1);
        LocalDate end = LocalDate.of(anchor.getYear(), 12, 31);
        String key = String.format("%04d", anchor.getYear());
        return new PeriodRange("YEAR", key, start.toString(), end.toString(), topN);
    }

    public String getPeriodType() { return periodType; }
    public String getPeriodKey() { return periodKey; }
    public String getStartDate() { return startDate; }
    public String getEndDate() { return endDate; }
    public int getTopN() { return topN; }

    @Override
    public String toString() {
        return periodType + "[" + periodKey + "]: " + startDate + ".." + endDate + " (topN=" + topN + ")";
    }
}
