"""Normalized Pydantic schemas for GitHub events and hot-repo snapshots."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

HEAT_WEIGHTS: dict[str, float] = {
    "WatchEvent": 3.0,
    "ForkEvent": 4.0,
    "ReleaseEvent": 3.5,
    "PullRequestEvent": 2.5,
    "IssuesEvent": 1.5,
    "PushEvent": 1.5,
    "CreateEvent": 1.2,
    "IssueCommentEvent": 1.0,
}
DEFAULT_HEAT_WEIGHT = 1.0


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso_to_ms(value: str | None, fallback_dt: datetime) -> tuple[str, int]:
    if not value:
        iso = _format_utc_iso(fallback_dt)
        return iso, int(fallback_dt.timestamp() * 1000)
    normalized = value.strip()
    dt = datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return _format_utc_iso(dt), int(dt.timestamp() * 1000)


class GitHubEventRecord(BaseModel):
    """Flattened GitHub public event record ready for Flink/Spark/ClickHouse ingestion."""

    event_id: str
    event_type: str
    action: str | None = None
    repo_id: int
    repo_name: str
    repo_url: str
    actor_id: int
    actor_login: str
    org_login: str | None = None
    is_public: bool = True
    event_time: str
    event_ts_ms: int
    collected_at: str
    collected_ts_ms: int
    commit_count: int | None = None
    ref: str | None = None
    pr_number: int | None = None
    pr_merged: bool | None = None
    issue_number: int | None = None
    forkee_full_name: str | None = None
    release_tag: str | None = None
    heat_weight: float = DEFAULT_HEAT_WEIGHT

    @classmethod
    def from_raw_event(
        cls,
        raw: dict[str, Any],
        collected_dt: datetime | None = None,
    ) -> GitHubEventRecord:
        """Parse a raw GitHub `/events` JSON object into a normalized record."""
        now_dt = (collected_dt or _utc_now()).astimezone(timezone.utc)
        collected_at = _format_utc_iso(now_dt)
        collected_ts_ms = int(now_dt.timestamp() * 1000)

        event_type = str(raw.get("type") or "UnknownEvent")
        repo = raw.get("repo") or {}
        actor = raw.get("actor") or {}
        org = raw.get("org") or {}
        payload = raw.get("payload") or {}

        repo_name = str(repo.get("name") or "")
        api_repo_url = str(repo.get("url") or "")
        repo_url = f"https://github.com/{repo_name}" if repo_name else api_repo_url

        event_time, event_ts_ms = _parse_iso_to_ms(raw.get("created_at"), now_dt)

        commits = payload.get("commits")
        commit_count: int | None = None
        if isinstance(commits, list):
            commit_count = len(commits)
        elif isinstance(payload.get("size"), int):
            commit_count = payload["size"]

        pr = payload.get("pull_request")
        pr_number: int | None = None
        pr_merged: bool | None = None
        if isinstance(pr, dict):
            if isinstance(pr.get("number"), int):
                pr_number = pr["number"]
            if isinstance(pr.get("merged"), bool):
                pr_merged = pr["merged"]
        elif isinstance(payload.get("number"), int) and event_type == "PullRequestEvent":
            pr_number = payload["number"]

        issue = payload.get("issue")
        issue_number: int | None = None
        if isinstance(issue, dict) and isinstance(issue.get("number"), int):
            issue_number = issue["number"]

        forkee = payload.get("forkee")
        forkee_full_name: str | None = None
        if isinstance(forkee, dict) and forkee.get("full_name"):
            forkee_full_name = str(forkee["full_name"])

        release = payload.get("release")
        release_tag: str | None = None
        if isinstance(release, dict) and release.get("tag_name"):
            release_tag = str(release["tag_name"])

        ref_val = payload.get("ref")
        ref_str = str(ref_val) if ref_val is not None else None
        action_val = payload.get("action")
        action_str = str(action_val) if action_val is not None else None

        return cls(
            event_id=str(raw["id"]),
            event_type=event_type,
            action=action_str,
            repo_id=int(repo.get("id") or 0),
            repo_name=repo_name,
            repo_url=repo_url,
            actor_id=int(actor.get("id") or 0),
            actor_login=str(actor.get("login") or ""),
            org_login=str(org["login"]) if isinstance(org, dict) and org.get("login") else None,
            is_public=bool(raw.get("public", True)),
            event_time=event_time,
            event_ts_ms=event_ts_ms,
            collected_at=collected_at,
            collected_ts_ms=collected_ts_ms,
            commit_count=commit_count,
            ref=ref_str,
            pr_number=pr_number,
            pr_merged=pr_merged,
            issue_number=issue_number,
            forkee_full_name=forkee_full_name,
            release_tag=release_tag,
            heat_weight=HEAT_WEIGHTS.get(event_type, DEFAULT_HEAT_WEIGHT),
        )

    def to_kafka_json(self) -> bytes:
        """Serialize record to UTF-8 JSON bytes for Kafka."""
        return json.dumps(self.model_dump(), ensure_ascii=False).encode("utf-8")


class GitHubRepoSnapshot(BaseModel):
    """Normalized repository snapshot from `/search/repositories`."""

    snapshot_id: str
    query_window: str
    rank: int
    repo_id: int
    repo_name: str
    owner_login: str
    owner_type: str
    description: str
    html_url: str
    language: str
    topics: list[str] = Field(default_factory=list)
    license_spdx: str
    stargazers_count: int
    forks_count: int
    open_issues_count: int
    watchers_count: int
    default_branch: str
    created_at: str
    updated_at: str
    pushed_at: str
    collected_at: str
    collected_ts_ms: int

    @classmethod
    def from_raw_repo(
        cls,
        raw: dict[str, Any],
        *,
        snapshot_id: str,
        query_window: str,
        rank: int,
        collected_dt: datetime | None = None,
    ) -> GitHubRepoSnapshot:
        """Parse a raw repository item from GitHub Search API."""
        now_dt = (collected_dt or _utc_now()).astimezone(timezone.utc)
        collected_at = _format_utc_iso(now_dt)
        collected_ts_ms = int(now_dt.timestamp() * 1000)

        owner = raw.get("owner") or {}
        license_obj = raw.get("license")
        license_spdx = "None"
        if isinstance(license_obj, dict) and license_obj.get("spdx_id"):
            license_spdx = str(license_obj["spdx_id"])

        raw_topics = raw.get("topics")
        topics = [str(t) for t in raw_topics] if isinstance(raw_topics, list) else []

        language = str(raw["language"]) if raw.get("language") else "Unknown"
        description = str(raw["description"]) if raw.get("description") is not None else ""

        return cls(
            snapshot_id=snapshot_id,
            query_window=query_window,
            rank=rank,
            repo_id=int(raw["id"]),
            repo_name=str(raw.get("full_name") or ""),
            owner_login=str(owner.get("login") or ""),
            owner_type=str(owner.get("type") or "User"),
            description=description,
            html_url=str(raw.get("html_url") or ""),
            language=language,
            topics=topics,
            license_spdx=license_spdx,
            stargazers_count=int(raw.get("stargazers_count") or 0),
            forks_count=int(raw.get("forks_count") or 0),
            open_issues_count=int(raw.get("open_issues_count") or 0),
            watchers_count=int(raw.get("watchers_count") or 0),
            default_branch=str(raw.get("default_branch") or "main"),
            created_at=str(raw.get("created_at") or collected_at),
            updated_at=str(raw.get("updated_at") or collected_at),
            pushed_at=str(raw.get("pushed_at") or collected_at),
            collected_at=collected_at,
            collected_ts_ms=collected_ts_ms,
        )

    def to_kafka_json(self) -> bytes:
        """Serialize snapshot to UTF-8 JSON bytes for Kafka."""
        return json.dumps(self.model_dump(), ensure_ascii=False).encode("utf-8")
