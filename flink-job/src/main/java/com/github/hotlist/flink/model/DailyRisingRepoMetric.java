package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Real-time rising repository POJO ranked by `stars_per_day`.
 */
public class DailyRisingRepoMetric implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String statDate;
    private int rank;
    private long repoId;
    private String repoName;
    private String repoUrl;
    private String language;
    private String description;
    private long stargazersCount;
    private long forksCount;
    private double forkToStarRatio;
    private long repoAgeDays;
    private double starsPerDay;
    private String updatedAt;
    private long updatedTsMs;
    private String dt;
    private String hr;

    public DailyRisingRepoMetric() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(statDate))
          .add(String.valueOf(rank))
          .add(String.valueOf(repoId))
          .add(safe(repoName))
          .add(safe(repoUrl))
          .add(safe(language))
          .add(safe(description))
          .add(String.valueOf(stargazersCount))
          .add(String.valueOf(forksCount))
          .add(String.valueOf(forkToStarRatio))
          .add(String.valueOf(repoAgeDays))
          .add(String.valueOf(starsPerDay))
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
    public long getRepoId() { return repoId; }
    public void setRepoId(long repoId) { this.repoId = repoId; }
    public String getRepoName() { return repoName; }
    public void setRepoName(String repoName) { this.repoName = repoName; }
    public String getRepoUrl() { return repoUrl; }
    public void setRepoUrl(String repoUrl) { this.repoUrl = repoUrl; }
    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public long getStargazersCount() { return stargazersCount; }
    public void setStargazersCount(long stargazersCount) { this.stargazersCount = stargazersCount; }
    public long getForksCount() { return forksCount; }
    public void setForksCount(long forksCount) { this.forksCount = forksCount; }
    public double getForkToStarRatio() { return forkToStarRatio; }
    public void setForkToStarRatio(double forkToStarRatio) { this.forkToStarRatio = forkToStarRatio; }
    public long getRepoAgeDays() { return repoAgeDays; }
    public void setRepoAgeDays(long repoAgeDays) { this.repoAgeDays = repoAgeDays; }
    public double getStarsPerDay() { return starsPerDay; }
    public void setStarsPerDay(double starsPerDay) { this.starsPerDay = starsPerDay; }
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
