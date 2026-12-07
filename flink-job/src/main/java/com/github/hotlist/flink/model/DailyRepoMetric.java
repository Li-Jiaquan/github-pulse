package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Real-time daily repository ranking & metrics POJO (resets at 00:00 each day).
 */
public class DailyRepoMetric implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String statDate;
    private boolean botFiltered = true;
    private int rank;
    private long repoId;
    private String repoName;
    private String repoOwner;
    private String repoShortName;
    private String repoUrl;
    private String language = "Unknown";

    private double totalHeatScore;
    private long totalEvents;
    private long starEvents;
    private long forkEvents;
    private long prEvents;
    private long issueEvents;
    private long pushEvents;
    private long releaseEvents;
    private long totalCommits;

    private String updatedAt;
    private long updatedTsMs;
    private String dt;
    private String hr;

    public DailyRepoMetric() {}

    public DailyRepoMetric copyWithRank(int newRank, long newUpdatedTsMs, String newUpdatedAt, String newHr) {
        DailyRepoMetric copy = new DailyRepoMetric();
        copy.statDate = this.statDate;
        copy.botFiltered = this.botFiltered;
        copy.rank = newRank;
        copy.repoId = this.repoId;
        copy.repoName = this.repoName;
        copy.repoOwner = this.repoOwner;
        copy.repoShortName = this.repoShortName;
        copy.repoUrl = this.repoUrl;
        copy.language = this.language;
        copy.totalHeatScore = this.totalHeatScore;
        copy.totalEvents = this.totalEvents;
        copy.starEvents = this.starEvents;
        copy.forkEvents = this.forkEvents;
        copy.prEvents = this.prEvents;
        copy.issueEvents = this.issueEvents;
        copy.pushEvents = this.pushEvents;
        copy.releaseEvents = this.releaseEvents;
        copy.totalCommits = this.totalCommits;
        copy.updatedAt = newUpdatedAt;
        copy.updatedTsMs = newUpdatedTsMs;
        copy.dt = this.dt;
        copy.hr = newHr;
        return copy;
    }

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(statDate))
          .add(String.valueOf(botFiltered))
          .add(String.valueOf(rank))
          .add(String.valueOf(repoId))
          .add(safe(repoName))
          .add(safe(repoOwner))
          .add(safe(repoShortName))
          .add(safe(repoUrl))
          .add(safe(language))
          .add(String.valueOf(totalHeatScore))
          .add(String.valueOf(totalEvents))
          .add(String.valueOf(starEvents))
          .add(String.valueOf(forkEvents))
          .add(String.valueOf(prEvents))
          .add(String.valueOf(issueEvents))
          .add(String.valueOf(pushEvents))
          .add(String.valueOf(releaseEvents))
          .add(String.valueOf(totalCommits))
          .add(safe(updatedAt))
          .add(String.valueOf(updatedTsMs))
          .add(safe(dt))
          .add(safe(hr));
        return sj.toString();
    }

    private static String safe(String v) {
        if (v == null) {
            return "";
        }
        return v.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    public String getStatDate() { return statDate; }
    public void setStatDate(String statDate) { this.statDate = statDate; }

    public boolean isBotFiltered() { return botFiltered; }
    public void setBotFiltered(boolean botFiltered) { this.botFiltered = botFiltered; }

    public int getRank() { return rank; }
    public void setRank(int rank) { this.rank = rank; }

    public long getRepoId() { return repoId; }
    public void setRepoId(long repoId) { this.repoId = repoId; }

    public String getRepoName() { return repoName; }
    public void setRepoName(String repoName) { this.repoName = repoName; }

    public String getRepoOwner() { return repoOwner; }
    public void setRepoOwner(String repoOwner) { this.repoOwner = repoOwner; }

    public String getRepoShortName() { return repoShortName; }
    public void setRepoShortName(String repoShortName) { this.repoShortName = repoShortName; }

    public String getRepoUrl() { return repoUrl; }
    public void setRepoUrl(String repoUrl) { this.repoUrl = repoUrl; }

    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }

    public double getTotalHeatScore() { return totalHeatScore; }
    public void setTotalHeatScore(double totalHeatScore) { this.totalHeatScore = totalHeatScore; }

    public long getTotalEvents() { return totalEvents; }
    public void setTotalEvents(long totalEvents) { this.totalEvents = totalEvents; }

    public long getStarEvents() { return starEvents; }
    public void setStarEvents(long starEvents) { this.starEvents = starEvents; }

    public long getForkEvents() { return forkEvents; }
    public void setForkEvents(long forkEvents) { this.forkEvents = forkEvents; }

    public long getPrEvents() { return prEvents; }
    public void setPrEvents(long prEvents) { this.prEvents = prEvents; }

    public long getIssueEvents() { return issueEvents; }
    public void setIssueEvents(long issueEvents) { this.issueEvents = issueEvents; }

    public long getPushEvents() { return pushEvents; }
    public void setPushEvents(long pushEvents) { this.pushEvents = pushEvents; }

    public long getReleaseEvents() { return releaseEvents; }
    public void setReleaseEvents(long releaseEvents) { this.releaseEvents = releaseEvents; }

    public long getTotalCommits() { return totalCommits; }
    public void setTotalCommits(long totalCommits) { this.totalCommits = totalCommits; }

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
