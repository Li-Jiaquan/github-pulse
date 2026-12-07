package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Real-time daily platform overview POJO (resets at 00:00 each day).
 */
public class DailyOverviewMetric implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String statDate;
    private String bucketTime = "00:00";
    private long totalEvents;
    private long humanEvents;
    private long botEvents;
    private long starEvents;
    private long forkEvents;

    private long engagementEvents;
    private long codeEvents;
    private long collaborationEvents;
    private long releaseEvents;
    private long otherEvents;

    private double totalHeatScore;
    private long activeRepoCount;
    private double avgIngestLatencyMs;

    private String updatedAt;
    private long updatedTsMs;
    private String dt;
    private String hr;

    public DailyOverviewMetric() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(statDate))
          .add(safe(bucketTime))
          .add(String.valueOf(totalEvents))
          .add(String.valueOf(humanEvents))
          .add(String.valueOf(botEvents))
          .add(String.valueOf(starEvents))
          .add(String.valueOf(forkEvents))
          .add(String.valueOf(engagementEvents))
          .add(String.valueOf(codeEvents))
          .add(String.valueOf(collaborationEvents))
          .add(String.valueOf(releaseEvents))
          .add(String.valueOf(otherEvents))
          .add(String.valueOf(totalHeatScore))
          .add(String.valueOf(activeRepoCount))
          .add(String.valueOf(avgIngestLatencyMs))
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

    public String getBucketTime() { return bucketTime; }
    public void setBucketTime(String bucketTime) { this.bucketTime = bucketTime; }

    public long getTotalEvents() { return totalEvents; }
    public void setTotalEvents(long totalEvents) { this.totalEvents = totalEvents; }

    public long getHumanEvents() { return humanEvents; }
    public void setHumanEvents(long humanEvents) { this.humanEvents = humanEvents; }

    public long getBotEvents() { return botEvents; }
    public void setBotEvents(long botEvents) { this.botEvents = botEvents; }

    public long getStarEvents() { return starEvents; }
    public void setStarEvents(long starEvents) { this.starEvents = starEvents; }

    public long getForkEvents() { return forkEvents; }
    public void setForkEvents(long forkEvents) { this.forkEvents = forkEvents; }

    public long getEngagementEvents() { return engagementEvents; }
    public void setEngagementEvents(long engagementEvents) { this.engagementEvents = engagementEvents; }

    public long getCodeEvents() { return codeEvents; }
    public void setCodeEvents(long codeEvents) { this.codeEvents = codeEvents; }

    public long getCollaborationEvents() { return collaborationEvents; }
    public void setCollaborationEvents(long collaborationEvents) { this.collaborationEvents = collaborationEvents; }

    public long getReleaseEvents() { return releaseEvents; }
    public void setReleaseEvents(long releaseEvents) { this.releaseEvents = releaseEvents; }

    public long getOtherEvents() { return otherEvents; }
    public void setOtherEvents(long otherEvents) { this.otherEvents = otherEvents; }

    public double getTotalHeatScore() { return totalHeatScore; }
    public void setTotalHeatScore(double totalHeatScore) { this.totalHeatScore = totalHeatScore; }

    public long getActiveRepoCount() { return activeRepoCount; }
    public void setActiveRepoCount(long activeRepoCount) { this.activeRepoCount = activeRepoCount; }

    public double getAvgIngestLatencyMs() { return avgIngestLatencyMs; }
    public void setAvgIngestLatencyMs(double avgIngestLatencyMs) { this.avgIngestLatencyMs = avgIngestLatencyMs; }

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
