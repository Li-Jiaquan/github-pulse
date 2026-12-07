"""Tests for Pydantic schemas and normalization logic."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from github_collector.schemas import GitHubEventRecord, GitHubRepoSnapshot


def test_event_record_watch_event() -> None:
    collected_dt = datetime(2026, 12, 7, 12, 0, 5, tzinfo=timezone.utc)
    raw = {
        "id": "1001",
        "type": "WatchEvent",
        "public": True,
        "created_at": "2026-12-07T12:00:00Z",
        "actor": {"id": 42, "login": "alice"},
        "repo": {"id": 99, "name": "apache/flink", "url": "https://api.github.com/repos/apache/flink"},
        "org": {"login": "apache"},
        "payload": {"action": "started"},
    }
    record = GitHubEventRecord.from_raw_event(raw, collected_dt=collected_dt)
    assert record.event_id == "1001"
    assert record.event_type == "WatchEvent"
    assert record.action == "started"
    assert record.repo_name == "apache/flink"
    assert record.repo_url == "https://github.com/apache/flink"
    assert record.org_login == "apache"
    assert record.heat_weight == 3.0
    assert record.event_ts_ms == int(datetime(2026, 12, 7, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    decoded = json.loads(record.to_kafka_json().decode("utf-8"))
    assert decoded["event_id"] == "1001"


def test_event_record_push_pr_fork_release_issue() -> None:
    push_rec = GitHubEventRecord.from_raw_event(
        {
            "id": "2001",
            "type": "PushEvent",
            "created_at": "2026-12-07T12:00:00Z",
            "actor": {"id": 1, "login": "dev"},
            "repo": {"id": 2, "name": "org/repo"},
            "payload": {"ref": "refs/heads/main", "commits": [{"sha": "a"}, {"sha": "b"}]},
        }
    )
    assert push_rec.commit_count == 2
    assert push_rec.ref == "refs/heads/main"
    assert push_rec.heat_weight == 1.5

    pr_rec = GitHubEventRecord.from_raw_event(
        {
            "id": "2002",
            "type": "PullRequestEvent",
            "created_at": "2026-12-07T12:00:00Z",
            "actor": {"id": 1, "login": "dev"},
            "repo": {"id": 2, "name": "org/repo"},
            "payload": {"action": "closed", "pull_request": {"number": 88, "merged": True}},
        }
    )
    assert pr_rec.pr_number == 88
    assert pr_rec.pr_merged is True
    assert pr_rec.heat_weight == 2.5

    fork_rec = GitHubEventRecord.from_raw_event(
        {
            "id": "2003",
            "type": "ForkEvent",
            "created_at": "2026-12-07T12:00:00Z",
            "actor": {"id": 1, "login": "dev"},
            "repo": {"id": 2, "name": "org/repo"},
            "payload": {"forkee": {"full_name": "dev/repo"}},
        }
    )
    assert fork_rec.forkee_full_name == "dev/repo"
    assert fork_rec.heat_weight == 4.0

    rel_rec = GitHubEventRecord.from_raw_event(
        {
            "id": "2004",
            "type": "ReleaseEvent",
            "created_at": "2026-12-07T12:00:00Z",
            "actor": {"id": 1, "login": "dev"},
            "repo": {"id": 2, "name": "org/repo"},
            "payload": {"action": "published", "release": {"tag_name": "v2.0.0"}},
        }
    )
    assert rel_rec.release_tag == "v2.0.0"
    assert rel_rec.heat_weight == 3.5

    issue_rec = GitHubEventRecord.from_raw_event(
        {
            "id": "2005",
            "type": "IssuesEvent",
            "created_at": "2026-12-07T12:00:00Z",
            "actor": {"id": 1, "login": "dev"},
            "repo": {"id": 2, "name": "org/repo"},
            "payload": {"action": "opened", "issue": {"number": 15}},
        }
    )
    assert issue_rec.issue_number == 15
    assert issue_rec.heat_weight == 1.5


def test_event_record_handles_missing_optional_fields() -> None:
    record = GitHubEventRecord.from_raw_event(
        {
            "id": "3001",
            "type": "CustomFutureEvent",
            "actor": {},
            "repo": {},
            "payload": None,
        }
    )
    assert record.event_id == "3001"
    assert record.org_login is None
    assert record.heat_weight == 1.0


def test_repo_snapshot_normalizes_null_fields() -> None:
    snap = GitHubRepoSnapshot.from_raw_repo(
        {
            "id": 777,
            "full_name": "someone/cool-project",
            "owner": {"login": "someone", "type": "User"},
            "description": None,
            "html_url": "https://github.com/someone/cool-project",
            "language": None,
            "topics": ["bigdata", "kafka"],
            "license": None,
            "stargazers_count": 500,
            "forks_count": 40,
            "open_issues_count": 5,
            "watchers_count": 500,
            "default_branch": "main",
            "created_at": "2026-12-06T00:00:00Z",
            "updated_at": "2026-12-07T00:00:00Z",
            "pushed_at": "2026-12-07T01:00:00Z",
        },
        snapshot_id="daily_rising_123",
        query_window="daily_rising",
        rank=1,
    )
    assert snap.language == "Unknown"
    assert snap.description == ""
    assert snap.license_spdx == "None"
    assert snap.topics == ["bigdata", "kafka"]
    assert snap.rank == 1
