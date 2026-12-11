"""GitHub REST API client with ETag caching, rate-limit tracking, and retries."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from github_collector.config import Settings
from github_collector.schemas import GitHubEventRecord, GitHubRepoSnapshot

logger = logging.getLogger(__name__)


class GitHubAPIError(RuntimeError):
    """Raised when a GitHub API request fails after retries."""


@dataclass
class RateLimitInfo:
    """Rate limit and polling metadata parsed from GitHub response headers."""

    limit: int | None = None
    remaining: int | None = None
    reset_ts: int | None = None
    poll_interval: int | None = None


@dataclass
class EventsFetchResult:
    """Result of a `/events` polling cycle."""

    events: list[GitHubEventRecord] = field(default_factory=list)
    etag: str | None = None
    not_modified: bool = False
    poll_interval: int | None = None
    rate_limit: RateLimitInfo = field(default_factory=RateLimitInfo)


@dataclass
class RepoFetchResult:
    """Result of a `/search/repositories` query."""

    snapshot_id: str
    query_window: str
    query: str
    repos: list[GitHubRepoSnapshot] = field(default_factory=list)
    rate_limit: RateLimitInfo = field(default_factory=RateLimitInfo)


def _parse_int_header(headers: httpx.Headers, name: str) -> int | None:
    raw = headers.get(name)
    if raw is None:
        return None
    try:
        return int(raw.strip())
    except ValueError:
        return None


def build_repo_search_query(preset: str, now: datetime | None = None) -> str:
    """Resolve a named preset or custom query string into a GitHub Search `q` parameter."""
    ref_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    normalized = preset.strip()
    if normalized == "daily_rising":
        since = (ref_dt - timedelta(days=1)).strftime("%Y-%m-%d")
        return f"created:>={since}"
    if normalized == "weekly_rising":
        since = (ref_dt - timedelta(days=7)).strftime("%Y-%m-%d")
        return f"created:>={since}"
    if normalized == "active_hot":
        since = (ref_dt - timedelta(days=1)).strftime("%Y-%m-%d")
        return f"pushed:>={since} stars:>=500"
    return normalized


class GitHubClient:
    """Synchronous GitHub REST API client tailored for continuous streaming collection."""

    def __init__(
        self,
        settings: Settings,
        *,
        stop_event: threading.Event | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._settings = settings
        self._stop_event = stop_event or threading.Event()
        self._events_etag: str | None = None
        self._last_rate_limit = RateLimitInfo()

        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "github-hotlist-collector/0.1",
        }
        if settings.github_token:
            headers["Authorization"] = f"Bearer {settings.github_token}"

        self._client = httpx.Client(
            base_url=settings.github_api_base.rstrip("/"),
            headers=headers,
            timeout=settings.github_timeout_seconds,
            transport=transport,
        )

    @property
    def last_rate_limit(self) -> RateLimitInfo:
        """Return the most recently observed rate-limit headers."""
        return self._last_rate_limit

    def __enter__(self) -> GitHubClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def _sleep_interruptible(self, seconds: float) -> None:
        if seconds <= 0:
            return
        self._stop_event.wait(timeout=seconds)

    def _update_rate_limit(self, headers: httpx.Headers) -> RateLimitInfo:
        info = RateLimitInfo(
            limit=_parse_int_header(headers, "X-RateLimit-Limit"),
            remaining=_parse_int_header(headers, "X-RateLimit-Remaining"),
            reset_ts=_parse_int_header(headers, "X-RateLimit-Reset"),
            poll_interval=_parse_int_header(headers, "X-Poll-Interval"),
        )
        self._last_rate_limit = info
        return info

    def _request_with_retry(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        max_attempts: int = 3,
    ) -> httpx.Response:
        last_error: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            if self._stop_event.is_set():
                raise GitHubAPIError("Collection stopped before completing GitHub request")
            try:
                response = self._client.request(method, path, params=params, headers=headers)
            except httpx.TransportError as exc:
                last_error = exc
                if attempt >= max_attempts:
                    break
                delay = float(2 ** (attempt - 1))
                logger.warning(
                    "GitHub request transport error (%s %s, attempt %d/%d): %s; retrying in %.1fs",
                    method,
                    path,
                    attempt,
                    max_attempts,
                    exc,
                    delay,
                )
                self._sleep_interruptible(delay)
                continue

            self._update_rate_limit(response.headers)

            if response.status_code == 429 or response.status_code >= 500:
                if attempt >= max_attempts:
                    raise GitHubAPIError(
                        f"GitHub API {method} {path} failed with HTTP {response.status_code}: {response.text[:300]}"
                    )
                retry_after = _parse_int_header(response.headers, "Retry-After")
                delay = float(retry_after) if retry_after is not None else float(2 ** (attempt - 1))
                logger.warning(
                    "GitHub API %s %s returned HTTP %d (attempt %d/%d); retrying in %.1fs",
                    method,
                    path,
                    response.status_code,
                    attempt,
                    max_attempts,
                    delay,
                )
                self._sleep_interruptible(delay)
                continue

            if response.status_code in (200, 304):
                return response

            if response.status_code == 403 and self._last_rate_limit.remaining == 0:
                raise GitHubAPIError(
                    f"GitHub API rate limit exhausted (reset_ts={self._last_rate_limit.reset_ts})"
                )

            raise GitHubAPIError(
                f"GitHub API {method} {path} returned HTTP {response.status_code}: {response.text[:300]}"
            )

        raise GitHubAPIError(f"GitHub API {method} {path} failed after {max_attempts} attempts: {last_error}")

    def acknowledge_events(self, etag: str | None) -> None:
        """Advance the conditional request only after Kafka delivery."""
        self._events_etag = etag

    def fetch_public_events(
        self,
        stop_after_id_check: Callable[[str], bool] | None = None,
    ) -> EventsFetchResult:
        """Fetch recent public events from `GET /events` using ETag conditional requests."""
        per_page = self._settings.github_events_per_page
        max_pages = self._settings.github_events_max_pages
        collected_dt = datetime.now(timezone.utc)
        records: list[GitHubEventRecord] = []
        etag = None
        hit_known_event = False
        has_more = False

        for page in range(1, max_pages + 1):
            req_headers: dict[str, str] = {}
            if page == 1 and self._events_etag:
                req_headers["If-None-Match"] = self._events_etag

            response = self._request_with_retry(
                "GET",
                "/events",
                params={"per_page": per_page, "page": page},
                headers=req_headers or None,
            )

            if page == 1 and response.status_code == 304:
                return EventsFetchResult(
                    events=[],
                    not_modified=True,
                    poll_interval=self._last_rate_limit.poll_interval,
                    rate_limit=self._last_rate_limit,
                )

            if page == 1:
                etag = response.headers.get("ETag")

            payload = response.json()
            if not isinstance(payload, list):
                raise GitHubAPIError(f"Unexpected /events payload type: {type(payload).__name__}")

            hit_known_event = False
            for raw_item in payload:
                if not isinstance(raw_item, dict) or "id" not in raw_item:
                    continue
                record = GitHubEventRecord.from_raw_event(raw_item, collected_dt=collected_dt)
                records.append(record)
                if stop_after_id_check and stop_after_id_check(record.event_id):
                    hit_known_event = True

            has_more = 'next' in response.links or len(payload) >= per_page
            if hit_known_event or not has_more:
                break

        if has_more and not hit_known_event and stop_after_id_check:
            logger.warning("GitHub /events page limit reached without a known event; older events may be missing")

        return EventsFetchResult(
            events=records,
            etag=etag,
            not_modified=False,
            poll_interval=self._last_rate_limit.poll_interval,
            rate_limit=self._last_rate_limit,
        )

    def fetch_hot_repos(
        self,
        preset: str,
        *,
        per_page: int | None = None,
        now: datetime | None = None,
    ) -> RepoFetchResult:
        """Fetch top starred repositories for a given preset or custom search query."""
        collected_dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        snapshot_id = f"{preset.strip()}_{int(time.time())}"
        query = build_repo_search_query(preset, now=collected_dt)
        page_size = per_page or self._settings.github_repos_per_page

        response = self._request_with_retry(
            "GET",
            "/search/repositories",
            params={
                "q": query,
                "sort": "stars",
                "order": "desc",
                "per_page": page_size,
                "page": 1,
            },
        )
        body = response.json()
        items = body.get("items") if isinstance(body, dict) else None
        if not isinstance(items, list):
            raise GitHubAPIError("Unexpected /search/repositories response format: missing 'items' list")

        repos: list[GitHubRepoSnapshot] = []
        for idx, raw_repo in enumerate(items, start=1):
            if not isinstance(raw_repo, dict) or "id" not in raw_repo:
                continue
            repos.append(
                GitHubRepoSnapshot.from_raw_repo(
                    raw_repo,
                    snapshot_id=snapshot_id,
                    query_window=preset.strip(),
                    rank=idx,
                    collected_dt=collected_dt,
                )
            )

        return RepoFetchResult(
            snapshot_id=snapshot_id,
            query_window=preset.strip(),
            query=query,
            repos=repos,
            rate_limit=self._last_rate_limit,
        )
