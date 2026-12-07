package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Real-time daily programming language ecosystem distribution POJO.
 */
public class DailyLanguageMetric implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String statDate;
    private int rank;
    private String language;
    private long repoCount;
    private long totalStars;
    private long totalForks;
    private double avgStarsPerDay;
    private String updatedAt;
    private long updatedTsMs;
    private String dt;
    private String hr;

    public DailyLanguageMetric() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(statDate))
          .add(String.valueOf(rank))
          .add(safe(language))
          .add(String.valueOf(repoCount))
          .add(String.valueOf(totalStars))
          .add(String.valueOf(totalForks))
          .add(String.valueOf(avgStarsPerDay))
          .add(safe(updatedAt))
          .add(String.valueOf(updatedTsMs))
          .add(safe(dt))
          .add(safe(hr));
        return sj.toString();
    }

    private static String safe(String v) {
        return v == null ? "" : v.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    public String getStatDate() { return statDate; }
    public void setStatDate(String statDate) { this.statDate = statDate; }
    public int getRank() { return rank; }
    public void setRank(int rank) { this.rank = rank; }
    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }
    public long getRepoCount() { return repoCount; }
    public void setRepoCount(long repoCount) { this.repoCount = repoCount; }
    public long getTotalStars() { return totalStars; }
    public void setTotalStars(long totalStars) { this.totalStars = totalStars; }
    public long getTotalForks() { return totalForks; }
    public void setTotalForks(long totalForks) { this.totalForks = totalForks; }
    public double getAvgStarsPerDay() { return avgStarsPerDay; }
    public void setAvgStarsPerDay(double avgStarsPerDay) { this.avgStarsPerDay = avgStarsPerDay; }
    public String getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(String updatedAt) { this.updatedAt = updatedAt; }
    public long getUpdatedTsMs() { return updatedTsMs; }
    public void setUpdatedTsMs(long updatedTsMs) { this.updatedTsMs = updatedTsMs; }
    @Override
    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }
    @Override
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
}
