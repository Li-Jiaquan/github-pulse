package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Cleaned, flattened DWD GitHub event POJO ready for HDFS/Hive ingestion.
 */
public class CleanedGitHubEvent implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String eventId;
    private String eventType;
    private String eventCategory;
    private String action;

    private long repoId;
    private String repoName;
    private String repoOwner;
    private String repoShortName;
    private String repoUrl;

    private long actorId;
    private String actorLogin;
    private boolean isBot;
    private String orgLogin;
    private boolean isPublic;

    private String eventTime;
    private long eventTsMs;
    private String collectedAt;
    private long collectedTsMs;
    private long ingestLatencyMs;

    private int commitCount;
    private String ref;
    private String branchOrTag;
    private int prNumber;
    private boolean prMerged;
    private int issueNumber;
    private String forkeeFullName;
    private String releaseTag;

    private double heatWeight;
    private String language = "Unknown";
    private String cleanedAt;
    private String dt;
    private String hr;

    public CleanedGitHubEvent() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(eventId))
          .add(safe(eventType))
          .add(safe(eventCategory))
          .add(safe(action))
          .add(String.valueOf(repoId))
          .add(safe(repoName))
          .add(safe(repoOwner))
          .add(safe(repoShortName))
          .add(safe(repoUrl))
          .add(String.valueOf(actorId))
          .add(safe(actorLogin))
          .add(String.valueOf(isBot))
          .add(safe(orgLogin))
          .add(String.valueOf(isPublic))
          .add(safe(eventTime))
          .add(String.valueOf(eventTsMs))
          .add(safe(collectedAt))
          .add(String.valueOf(collectedTsMs))
          .add(String.valueOf(ingestLatencyMs))
          .add(String.valueOf(commitCount))
          .add(safe(ref))
          .add(safe(branchOrTag))
          .add(String.valueOf(prNumber))
          .add(String.valueOf(prMerged))
          .add(String.valueOf(issueNumber))
          .add(safe(forkeeFullName))
          .add(safe(releaseTag))
          .add(String.valueOf(heatWeight))
          .add(safe(language))
          .add(safe(cleanedAt))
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

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public String getEventCategory() { return eventCategory; }
    public void setEventCategory(String eventCategory) { this.eventCategory = eventCategory; }

    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }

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

    public long getActorId() { return actorId; }
    public void setActorId(long actorId) { this.actorId = actorId; }

    public String getActorLogin() { return actorLogin; }
    public void setActorLogin(String actorLogin) { this.actorLogin = actorLogin; }

    public boolean isBot() { return isBot; }
    public void setBot(boolean bot) { isBot = bot; }

    public String getOrgLogin() { return orgLogin; }
    public void setOrgLogin(String orgLogin) { this.orgLogin = orgLogin; }

    public boolean isPublic() { return isPublic; }
    public void setPublic(boolean aPublic) { isPublic = aPublic; }

    public String getEventTime() { return eventTime; }
    public void setEventTime(String eventTime) { this.eventTime = eventTime; }

    public long getEventTsMs() { return eventTsMs; }
    public void setEventTsMs(long eventTsMs) { this.eventTsMs = eventTsMs; }

    public String getCollectedAt() { return collectedAt; }
    public void setCollectedAt(String collectedAt) { this.collectedAt = collectedAt; }

    public long getCollectedTsMs() { return collectedTsMs; }
    public void setCollectedTsMs(long collectedTsMs) { this.collectedTsMs = collectedTsMs; }

    public long getIngestLatencyMs() { return ingestLatencyMs; }
    public void setIngestLatencyMs(long ingestLatencyMs) { this.ingestLatencyMs = ingestLatencyMs; }

    public int getCommitCount() { return commitCount; }
    public void setCommitCount(int commitCount) { this.commitCount = commitCount; }

    public String getRef() { return ref; }
    public void setRef(String ref) { this.ref = ref; }

    public String getBranchOrTag() { return branchOrTag; }
    public void setBranchOrTag(String branchOrTag) { this.branchOrTag = branchOrTag; }

    public int getPrNumber() { return prNumber; }
    public void setPrNumber(int prNumber) { this.prNumber = prNumber; }

    public boolean isPrMerged() { return prMerged; }
    public void setPrMerged(boolean prMerged) { this.prMerged = prMerged; }

    public int getIssueNumber() { return issueNumber; }
    public void setIssueNumber(int issueNumber) { this.issueNumber = issueNumber; }

    public String getForkeeFullName() { return forkeeFullName; }
    public void setForkeeFullName(String forkeeFullName) { this.forkeeFullName = forkeeFullName; }

    public String getReleaseTag() { return releaseTag; }
    public void setReleaseTag(String releaseTag) { this.releaseTag = releaseTag; }

    public double getHeatWeight() { return heatWeight; }
    public void setHeatWeight(double heatWeight) { this.heatWeight = heatWeight; }

    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }

    public String getCleanedAt() { return cleanedAt; }
    public void setCleanedAt(String cleanedAt) { this.cleanedAt = cleanedAt; }

    @Override
    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }

    @Override
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
}
