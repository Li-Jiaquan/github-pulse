package com.github.hotlist.flink.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

/**
 * Raw DTO matching the `github-events` JSON payload produced by `collector`.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class RawGitHubEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("action")
    private String action;

    @JsonProperty("repo_id")
    private Long repoId;

    @JsonProperty("repo_name")
    private String repoName;

    @JsonProperty("repo_url")
    private String repoUrl;

    @JsonProperty("actor_id")
    private Long actorId;

    @JsonProperty("actor_login")
    private String actorLogin;

    @JsonProperty("org_login")
    private String orgLogin;

    @JsonProperty("is_public")
    private Boolean isPublic;

    @JsonProperty("event_time")
    private String eventTime;

    @JsonProperty("event_ts_ms")
    private Long eventTsMs;

    @JsonProperty("collected_at")
    private String collectedAt;

    @JsonProperty("collected_ts_ms")
    private Long collectedTsMs;

    @JsonProperty("commit_count")
    private Integer commitCount;

    @JsonProperty("ref")
    private String ref;

    @JsonProperty("pr_number")
    private Integer prNumber;

    @JsonProperty("pr_merged")
    private Boolean prMerged;

    @JsonProperty("issue_number")
    private Integer issueNumber;

    @JsonProperty("forkee_full_name")
    private String forkeeFullName;

    @JsonProperty("release_tag")
    private String releaseTag;

    @JsonProperty("heat_weight")
    private Double heatWeight;

    public RawGitHubEvent() {}

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }

    public Long getRepoId() { return repoId; }
    public void setRepoId(Long repoId) { this.repoId = repoId; }

    public String getRepoName() { return repoName; }
    public void setRepoName(String repoName) { this.repoName = repoName; }

    public String getRepoUrl() { return repoUrl; }
    public void setRepoUrl(String repoUrl) { this.repoUrl = repoUrl; }

    public Long getActorId() { return actorId; }
    public void setActorId(Long actorId) { this.actorId = actorId; }

    public String getActorLogin() { return actorLogin; }
    public void setActorLogin(String actorLogin) { this.actorLogin = actorLogin; }

    public String getOrgLogin() { return orgLogin; }
    public void setOrgLogin(String orgLogin) { this.orgLogin = orgLogin; }

    public Boolean getIsPublic() { return isPublic; }
    public void setIsPublic(Boolean isPublic) { this.isPublic = isPublic; }

    public String getEventTime() { return eventTime; }
    public void setEventTime(String eventTime) { this.eventTime = eventTime; }

    public Long getEventTsMs() { return eventTsMs; }
    public void setEventTsMs(Long eventTsMs) { this.eventTsMs = eventTsMs; }

    public String getCollectedAt() { return collectedAt; }
    public void setCollectedAt(String collectedAt) { this.collectedAt = collectedAt; }

    public Long getCollectedTsMs() { return collectedTsMs; }
    public void setCollectedTsMs(Long collectedTsMs) { this.collectedTsMs = collectedTsMs; }

    public Integer getCommitCount() { return commitCount; }
    public void setCommitCount(Integer commitCount) { this.commitCount = commitCount; }

    public String getRef() { return ref; }
    public void setRef(String ref) { this.ref = ref; }

    public Integer getPrNumber() { return prNumber; }
    public void setPrNumber(Integer prNumber) { this.prNumber = prNumber; }

    public Boolean getPrMerged() { return prMerged; }
    public void setPrMerged(Boolean prMerged) { this.prMerged = prMerged; }

    public Integer getIssueNumber() { return issueNumber; }
    public void setIssueNumber(Integer issueNumber) { this.issueNumber = issueNumber; }

    public String getForkeeFullName() { return forkeeFullName; }
    public void setForkeeFullName(String forkeeFullName) { this.forkeeFullName = forkeeFullName; }

    public String getReleaseTag() { return releaseTag; }
    public void setReleaseTag(String releaseTag) { this.releaseTag = releaseTag; }

    public Double getHeatWeight() { return heatWeight; }
    public void setHeatWeight(Double heatWeight) { this.heatWeight = heatWeight; }
}
