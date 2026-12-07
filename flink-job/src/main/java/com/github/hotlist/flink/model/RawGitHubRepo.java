package com.github.hotlist.flink.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.util.List;

/**
 * Raw DTO matching the `github-hot-repos` JSON payload produced by `collector`.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class RawGitHubRepo implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("snapshot_id")
    private String snapshotId;

    @JsonProperty("query_window")
    private String queryWindow;

    @JsonProperty("rank")
    private Integer rank;

    @JsonProperty("repo_id")
    private Long repoId;

    @JsonProperty("repo_name")
    private String repoName;

    @JsonProperty("owner_login")
    private String ownerLogin;

    @JsonProperty("owner_type")
    private String ownerType;

    @JsonProperty("description")
    private String description;

    @JsonProperty("html_url")
    private String htmlUrl;

    @JsonProperty("language")
    private String language;

    @JsonProperty("topics")
    private List<String> topics;

    @JsonProperty("license_spdx")
    private String licenseSpdx;

    @JsonProperty("stargazers_count")
    private Long stargazersCount;

    @JsonProperty("forks_count")
    private Long forksCount;

    @JsonProperty("open_issues_count")
    private Long openIssuesCount;

    @JsonProperty("watchers_count")
    private Long watchersCount;

    @JsonProperty("default_branch")
    private String defaultBranch;

    @JsonProperty("created_at")
    private String createdAt;

    @JsonProperty("updated_at")
    private String updatedAt;

    @JsonProperty("pushed_at")
    private String pushedAt;

    @JsonProperty("collected_at")
    private String collectedAt;

    @JsonProperty("collected_ts_ms")
    private Long collectedTsMs;

    public RawGitHubRepo() {}

    public String getSnapshotId() { return snapshotId; }
    public void setSnapshotId(String snapshotId) { this.snapshotId = snapshotId; }

    public String getQueryWindow() { return queryWindow; }
    public void setQueryWindow(String queryWindow) { this.queryWindow = queryWindow; }

    public Integer getRank() { return rank; }
    public void setRank(Integer rank) { this.rank = rank; }

    public Long getRepoId() { return repoId; }
    public void setRepoId(Long repoId) { this.repoId = repoId; }

    public String getRepoName() { return repoName; }
    public void setRepoName(String repoName) { this.repoName = repoName; }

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

    public List<String> getTopics() { return topics; }
    public void setTopics(List<String> topics) { this.topics = topics; }

    public String getLicenseSpdx() { return licenseSpdx; }
    public void setLicenseSpdx(String licenseSpdx) { this.licenseSpdx = licenseSpdx; }

    public Long getStargazersCount() { return stargazersCount; }
    public void setStargazersCount(Long stargazersCount) { this.stargazersCount = stargazersCount; }

    public Long getForksCount() { return forksCount; }
    public void setForksCount(Long forksCount) { this.forksCount = forksCount; }

    public Long getOpenIssuesCount() { return openIssuesCount; }
    public void setOpenIssuesCount(Long openIssuesCount) { this.openIssuesCount = openIssuesCount; }

    public Long getWatchersCount() { return watchersCount; }
    public void setWatchersCount(Long watchersCount) { this.watchersCount = watchersCount; }

    public String getDefaultBranch() { return defaultBranch; }
    public void setDefaultBranch(String defaultBranch) { this.defaultBranch = defaultBranch; }

    public String getCreatedAt() { return createdAt; }
    public void setCreatedAt(String createdAt) { this.createdAt = createdAt; }

    public String getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(String updatedAt) { this.updatedAt = updatedAt; }

    public String getPushedAt() { return pushedAt; }
    public void setPushedAt(String pushedAt) { this.pushedAt = pushedAt; }

    public String getCollectedAt() { return collectedAt; }
    public void setCollectedAt(String collectedAt) { this.collectedAt = collectedAt; }

    public Long getCollectedTsMs() { return collectedTsMs; }
    public void setCollectedTsMs(Long collectedTsMs) { this.collectedTsMs = collectedTsMs; }
}
