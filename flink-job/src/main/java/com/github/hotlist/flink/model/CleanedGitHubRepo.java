package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Cleaned, enriched DWD GitHub hot-repo snapshot POJO ready for HDFS/Hive ingestion.
 */
public class CleanedGitHubRepo implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String snapshotId;
    private String queryWindow;
    private int rank;

    private long repoId;
    private String repoName;
    private String repoOwner;
    private String repoShortName;
    private String ownerLogin;
    private String ownerType;

    private String description;
    private String htmlUrl;
    private String language;
    private String topicsCsv;
    private int topicCount;
    private String licenseSpdx;

    private long stargazersCount;
    private long forksCount;
    private long openIssuesCount;
    private long watchersCount;
    private String defaultBranch;

    private double forkToStarRatio;
    private double issueToStarRatio;
    private long repoAgeDays;
    private double starsPerDay;

    private String createdAt;
    private String updatedAt;
    private String pushedAt;
    private String collectedAt;
    private long collectedTsMs;
    private String cleanedAt;
    private String dt;
    private String hr;

    public CleanedGitHubRepo() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(snapshotId))
          .add(safe(queryWindow))
          .add(String.valueOf(rank))
          .add(String.valueOf(repoId))
          .add(safe(repoName))
          .add(safe(repoOwner))
          .add(safe(repoShortName))
          .add(safe(ownerLogin))
          .add(safe(ownerType))
          .add(safe(description))
          .add(safe(htmlUrl))
          .add(safe(language))
          .add(safe(topicsCsv))
          .add(String.valueOf(topicCount))
          .add(safe(licenseSpdx))
          .add(String.valueOf(stargazersCount))
          .add(String.valueOf(forksCount))
          .add(String.valueOf(openIssuesCount))
          .add(String.valueOf(watchersCount))
          .add(safe(defaultBranch))
          .add(String.valueOf(forkToStarRatio))
          .add(String.valueOf(issueToStarRatio))
          .add(String.valueOf(repoAgeDays))
          .add(String.valueOf(starsPerDay))
          .add(safe(createdAt))
          .add(safe(updatedAt))
          .add(safe(pushedAt))
          .add(safe(collectedAt))
          .add(String.valueOf(collectedTsMs))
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

    public String getSnapshotId() { return snapshotId; }
    public void setSnapshotId(String snapshotId) { this.snapshotId = snapshotId; }

    public String getQueryWindow() { return queryWindow; }
    public void setQueryWindow(String queryWindow) { this.queryWindow = queryWindow; }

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

    public String getOwnerLogin() { return ownerLogin; }
    public void setOwnerLogin(String ownerLogin) { this.ownerLogin = ownerLogin; }

    public String getOwnerType() { return ownerType; }
    public void setOwnerType(String ownerType) { this.ownerType = ownerType; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public String getHtmlUrl() { return htmlUrl; }
    public void setHtmlUrl(String htmlUrl) { this.htmlUrl = htmlUrl; }

    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }

    public String getTopicsCsv() { return topicsCsv; }
    public void setTopicsCsv(String topicsCsv) { this.topicsCsv = topicsCsv; }

    public int getTopicCount() { return topicCount; }
    public void setTopicCount(int topicCount) { this.topicCount = topicCount; }

    public String getLicenseSpdx() { return licenseSpdx; }
    public void setLicenseSpdx(String licenseSpdx) { this.licenseSpdx = licenseSpdx; }

    public long getStargazersCount() { return stargazersCount; }
    public void setStargazersCount(long stargazersCount) { this.stargazersCount = stargazersCount; }

    public long getForksCount() { return forksCount; }
    public void setForksCount(long forksCount) { this.forksCount = forksCount; }

    public long getOpenIssuesCount() { return openIssuesCount; }
    public void setOpenIssuesCount(long openIssuesCount) { this.openIssuesCount = openIssuesCount; }

    public long getWatchersCount() { return watchersCount; }
    public void setWatchersCount(long watchersCount) { this.watchersCount = watchersCount; }

    public String getDefaultBranch() { return defaultBranch; }
    public void setDefaultBranch(String defaultBranch) { this.defaultBranch = defaultBranch; }

    public double getForkToStarRatio() { return forkToStarRatio; }
    public void setForkToStarRatio(double forkToStarRatio) { this.forkToStarRatio = forkToStarRatio; }

    public double getIssueToStarRatio() { return issueToStarRatio; }
    public void setIssueToStarRatio(double issueToStarRatio) { this.issueToStarRatio = issueToStarRatio; }

    public long getRepoAgeDays() { return repoAgeDays; }
    public void setRepoAgeDays(long repoAgeDays) { this.repoAgeDays = repoAgeDays; }

    public double getStarsPerDay() { return starsPerDay; }
    public void setStarsPerDay(double starsPerDay) { this.starsPerDay = starsPerDay; }

    public String getCreatedAt() { return createdAt; }
    public void setCreatedAt(String createdAt) { this.createdAt = createdAt; }

    public String getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(String updatedAt) { this.updatedAt = updatedAt; }

    public String getPushedAt() { return pushedAt; }
    public void setPushedAt(String pushedAt) { this.pushedAt = pushedAt; }

    public String getCollectedAt() { return collectedAt; }
    public void setCollectedAt(String collectedAt) { this.collectedAt = collectedAt; }

    public long getCollectedTsMs() { return collectedTsMs; }
    public void setCollectedTsMs(long collectedTsMs) { this.collectedTsMs = collectedTsMs; }

    public String getCleanedAt() { return cleanedAt; }
    public void setCleanedAt(String cleanedAt) { this.cleanedAt = cleanedAt; }

    @Override
    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }

    @Override
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
}
