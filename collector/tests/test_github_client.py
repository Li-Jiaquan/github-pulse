"""Tests for GitHubClient using httpx.MockTransport."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import httpx

from github_collector.config import Settings
from github_collector.github_client import GitHubClient, build_repo_search_query


def _make_event(event_id: str, repo_name: str = "org/repo") -> dict:
    return {
        "id": event_id,
        "type": "WatchEvent",
        "created_at": "2026-12-07T12:00:00Z",
        "actor": {"id": 1, "login": "user1"},
        "repo": {"id": 10, "name": repo_name},
        "payload": {"action": "started"},
    }


def test_fetch_public_events_etag_and_304() -> None:
    calls: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(dict(request.headers))
        if request.headers.get("if-none-match") == '"etag-v1"':
            return httpx.Response(
                304,
                headers={"X-Poll-Interval": "75", "X-RateLimit-Remaining": "4998", "X-RateLimit-Limit": "5000"},
            )
        return httpx.Response(
            200,
            headers={
                "ETag": '"etag-v1"',
                "X-Poll-Interval": "60",
                "X-RateLimit-Remaining": "4999",
                "X-RateLimit-Limit": "5000",
            },
            json=[_make_event("100")],
        )

    settings = Settings(github_events_per_page=10, github_events_max_pages=2)
    with GitHubClient(settings, transport=httpx.MockTransport(handler)) as client:
        first = client.fetch_public_events()
        assert first.not_modified is False
        assert len(first.events) == 1
        assert first.poll_interval == 60
        assert first.rate_limit.remaining == 4999

        client.acknowledge_events(first.etag)
        second = client.fetch_public_events()
        assert second.not_modified is True
        assert second.events == []
        assert second.poll_interval == 75
        assert calls[1].get("if-none-match") == '"etag-v1"'


def test_fetch_public_events_stops_early_on_known_id() -> None:
    requested_pages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page", "1")
        requested_pages.append(page)
        if page == "1":
            return httpx.Response(200, json=[_make_event("202"), _make_event("201")])
        return httpx.Response(200, json=[_make_event("200"), _make_event("199")])

    settings = Settings(github_events_per_page=2, github_events_max_pages=3)
    with GitHubClient(settings, transport=httpx.MockTransport(handler)) as client:
        res = client.fetch_public_events(stop_after_id_check=lambda eid: eid == "201")
        assert requested_pages == ["1"]
        assert [e.event_id for e in res.events] == ["202", "201"]


def test_request_retries_on_5xx() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 2:
            return httpx.Response(502, text="Bad Gateway")
        return httpx.Response(200, json=[_make_event("300")])

    settings = Settings(github_events_per_page=10, github_events_max_pages=1)
    with GitHubClient(settings, transport=httpx.MockTransport(handler)) as client:
        res = client.fetch_public_events()
        assert attempts == 2
        assert len(res.events) == 1


def test_build_repo_search_query_and_fetch_hot_repos() -> None:
    ref_dt = datetime(2026, 12, 7, 10, 0, 0, tzinfo=timezone.utc)
    assert build_repo_search_query("daily_rising", now=ref_dt) == "created:>=2026-12-06"
    assert build_repo_search_query("weekly_rising", now=ref_dt) == "created:>=2026-11-30"
    assert build_repo_search_query("active_hot", now=ref_dt) == "pushed:>=2026-12-06 stars:>=500"
    assert build_repo_search_query("language:rust stars:>100", now=ref_dt) == "language:rust stars:>100"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/search/repositories"
        payload = {
            "total_count": 1,
            "items": [
                {
                    "id": 9001,
                    "full_name": "ai-org/stream-viz",
                    "owner": {"login": "ai-org", "type": "Organization"},
                    "description": "Real-time viz",
                    "html_url": "https://github.com/ai-org/stream-viz",
                    "language": "Python",
                    "topics": ["kafka", "flink"],
                    "license": {"spdx_id": "Apache-2.0"},
                    "stargazers_count": 320,
                    "forks_count": 25,
                    "open_issues_count": 3,
                    "watchers_count": 320,
                    "default_branch": "main",
                    "created_at": "2026-12-06T08:00:00Z",
                    "updated_at": "2026-12-07T08:00:00Z",
                    "pushed_at": "2026-12-07T09:00:00Z",
                }
            ],
        }
        return httpx.Response(200, content=json.dumps(payload), headers={"X-RateLimit-Remaining": "29"})

    settings = Settings(github_repos_per_page=10)
    with GitHubClient(settings, transport=httpx.MockTransport(handler)) as client:
        res = client.fetch_hot_repos("daily_rising", now=ref_dt)
        assert res.query == "created:>=2026-12-06"
        assert len(res.repos) == 1
        assert res.repos[0].repo_name == "ai-org/stream-viz"
        assert res.repos[0].license_spdx == "Apache-2.0"
