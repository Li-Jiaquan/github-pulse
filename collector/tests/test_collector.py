"""End-to-end collector tests using mocked GitHubClient and DryRunSink."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from github_collector.collector import DeliveryError, GitHubCollector
from github_collector.config import Settings
from github_collector.github_client import EventsFetchResult, RateLimitInfo, RepoFetchResult
from github_collector.kafka_sink import DryRunSink
from github_collector.schemas import GitHubEventRecord, GitHubRepoSnapshot


class _FakeGitHubClient:
    def __init__(self) -> None:
        self.last_rate_limit = RateLimitInfo(limit=5000, remaining=4990, reset_ts=9999999999, poll_interval=60)
        self.closed = False
        self.acknowledged_etags = []

    def acknowledge_events(self, etag):
        self.acknowledged_etags.append(etag)

    def fetch_public_events(self, stop_after_id_check=None) -> EventsFetchResult:
        e1 = GitHubEventRecord.from_raw_event(
            {
                "id": "10",
                "type": "WatchEvent",
                "created_at": "2026-12-07T12:00:02Z",
                "actor": {"id": 1, "login": "u1"},
                "repo": {"id": 100, "name": "org/a"},
                "payload": {"action": "started"},
            }
        )
        e2 = GitHubEventRecord.from_raw_event(
            {
                "id": "9",
                "type": "ForkEvent",
                "created_at": "2026-12-07T12:00:01Z",
                "actor": {"id": 2, "login": "u2"},
                "repo": {"id": 101, "name": "org/b"},
                "payload": {"forkee": {"full_name": "u2/b"}},
            }
        )
        return EventsFetchResult(
            events=[e1, e2],
            etag='"events-v1"',
            not_modified=False,
            poll_interval=60,
            rate_limit=self.last_rate_limit,
        )

    def fetch_hot_repos(self, preset: str) -> RepoFetchResult:
        snap = GitHubRepoSnapshot.from_raw_repo(
            {
                "id": 555,
                "full_name": "org/hot-repo",
                "owner": {"login": "org", "type": "Organization"},
                "description": "Hot project",
                "html_url": "https://github.com/org/hot-repo",
                "language": "Python",
                "topics": ["streaming"],
                "license": {"spdx_id": "MIT"},
                "stargazers_count": 900,
                "forks_count": 100,
                "open_issues_count": 12,
                "watchers_count": 900,
                "default_branch": "main",
                "created_at": "2026-12-06T00:00:00Z",
                "updated_at": "2026-12-07T00:00:00Z",
                "pushed_at": "2026-12-07T01:00:00Z",
            },
            snapshot_id=f"{preset}_1",
            query_window=preset,
            rank=1,
        )
        return RepoFetchResult(
            snapshot_id=f"{preset}_1",
            query_window=preset,
            query="created:>=2026-12-06",
            repos=[snap],
            rate_limit=self.last_rate_limit,
        )

    def close(self) -> None:
        self.closed = True


def test_collector_run_once_dedup_and_dump_file(tmp_path: Path) -> None:
    dump_path = tmp_path / "dump.jsonl"
    settings = Settings(github_repo_presets=["daily_rising", "active_hot"])
    client = _FakeGitHubClient()
    sink = DryRunSink(dump_file=dump_path)
    collector = GitHubCollector(settings, client, sink)  # type: ignore[arg-type]

    # First pass: 2 events + 2 repos
    assert collector.collect_events_once() == 2
    # Second pass: same 2 events should be deduplicated
    assert collector.collect_events_once() == 0

    summary = collector.run_once(mode="repos")
    assert summary["repos_sent"] == 2
    assert client.closed is True
    assert sink.topic_counts == {"github-events": 2, "github-hot-repos": 2}

    lines = dump_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 4
    first_record = json.loads(lines[0])
    assert first_record["topic"] == "github-events"
    assert first_record["key"] == "org/b"  # oldest-to-newest ordering
    assert first_record["payload"]["event_id"] == "9"


def test_undelivered_events_survive_restart(tmp_path: Path) -> None:
    class FailingSink(DryRunSink):
        def flush(self, timeout: float = 10.0) -> int:
            return 1

    outbox = tmp_path / "pending.json"
    settings = Settings(github_events_outbox_path=outbox)
    client = _FakeGitHubClient()
    collector = GitHubCollector(settings, client, FailingSink())
    with pytest.raises(DeliveryError):
        collector.collect_events_once()
    assert outbox.is_file()
    assert not client.acknowledged_etags

    sink = DryRunSink()
    restarted = GitHubCollector(settings, client, sink)
    assert restarted.collect_events_once() == 2
    assert client.acknowledged_etags == ['"events-v1"']
    assert not outbox.exists()
    assert restarted.collect_events_once() == 0
    assert sink.topic_counts == {"github-events": 2}
