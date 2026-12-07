"""Orchestrator for continuous GitHub events and hot-repo snapshot collection."""

from __future__ import annotations

import logging
import threading
import time
from typing import Literal

from github_collector.config import Settings
from github_collector.dedup import BoundedEventDeduplicator
from github_collector.github_client import GitHubAPIError, GitHubClient, RateLimitInfo
from github_collector.kafka_sink import MessageSink

logger = logging.getLogger(__name__)

CollectorMode = Literal["all", "events", "repos"]


class GitHubCollector:
    """Coordinates GitHub API polling, deduplication, and Kafka delivery."""

    def __init__(
        self,
        settings: Settings,
        client: GitHubClient,
        sink: MessageSink,
        *,
        deduplicator: BoundedEventDeduplicator | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        self._settings = settings
        self._client = client
        self._sink = sink
        self._dedup = deduplicator or BoundedEventDeduplicator(max_size=settings.github_dedup_capacity)
        self._stop_event = stop_event or threading.Event()
        self._last_events_poll_interval = settings.github_events_poll_interval

    @property
    def last_events_poll_interval(self) -> int:
        return self._last_events_poll_interval

    def collect_events_once(self) -> int:
        """Fetch public events, deduplicate by event_id, and send new events to Kafka."""
        result = self._client.fetch_public_events(stop_after_id_check=self._dedup.contains)

        if result.poll_interval is not None and self._settings.github_respect_poll_interval:
            self._last_events_poll_interval = max(
                self._settings.github_events_poll_interval,
                result.poll_interval,
            )
        else:
            self._last_events_poll_interval = self._settings.github_events_poll_interval

        if result.not_modified:
            logger.info(
                "GET /events -> 304 Not Modified (next_poll=%ds, rate_remaining=%s)",
                self._last_events_poll_interval,
                result.rate_limit.remaining,
            )
            return 0

        new_count = 0
        dup_count = 0
        # Send oldest-to-newest within the batch so downstream stream order is cleaner.
        for record in reversed(result.events):
            if not self._dedup.add(record.event_id):
                dup_count += 1
                continue
            self._sink.send(
                topic=self._settings.kafka_events_topic,
                key=record.repo_name,
                value=record.to_kafka_json(),
            )
            new_count += 1

        self._sink.flush()
        logger.info(
            "Events batch complete: fetched=%d new_sent=%d dup_skipped=%d dedup_size=%d "
            "next_poll=%ds rate_remaining=%s/%s",
            len(result.events),
            new_count,
            dup_count,
            len(self._dedup),
            self._last_events_poll_interval,
            result.rate_limit.remaining,
            result.rate_limit.limit,
        )
        return new_count

    def collect_repos_once(self) -> int:
        """Fetch top repositories for each configured preset and send snapshots to Kafka."""
        total_sent = 0
        for preset in self._settings.github_repo_presets:
            if self._stop_event.is_set():
                break
            result = self._client.fetch_hot_repos(preset)
            for repo in result.repos:
                self._sink.send(
                    topic=self._settings.kafka_repos_topic,
                    key=repo.repo_name,
                    value=repo.to_kafka_json(),
                )
            self._sink.flush()
            total_sent += len(result.repos)
            logger.info(
                "Hot repos snapshot complete: preset=%s query=%r sent=%d rate_remaining=%s/%s",
                preset,
                result.query,
                len(result.repos),
                result.rate_limit.remaining,
                result.rate_limit.limit,
            )
        return total_sent

    def run_once(self, mode: CollectorMode = "all") -> dict[str, int]:
        """Execute a single collection pass for the selected mode."""
        summary: dict[str, int] = {"events_sent": 0, "repos_sent": 0}
        try:
            if mode in ("all", "events"):
                summary["events_sent"] = self.collect_events_once()
            if mode in ("all", "repos"):
                summary["repos_sent"] = self.collect_repos_once()
        finally:
            self._sink.flush()
            self._sink.close()
            self._client.close()
        return summary

    def _compute_rate_limit_backoff(self, rate_limit: RateLimitInfo) -> float:
        if rate_limit.remaining is not None and rate_limit.remaining <= 2 and rate_limit.reset_ts:
            wait_sec = max(1.0, rate_limit.reset_ts - time.time() + 2.0)
            return min(wait_sec, 3600.0)
        return 0.0

    def run_forever(self, mode: CollectorMode = "all") -> None:
        """Continuously poll GitHub APIs on independent schedules until stop_event is set."""
        run_events = mode in ("all", "events")
        run_repos = mode in ("all", "repos")

        now = time.monotonic()
        next_events_at = now if run_events else float("inf")
        next_repos_at = now if run_repos else float("inf")

        logger.info(
            "Starting GitHub collector loop (mode=%s, events_topic=%s, repos_topic=%s)",
            mode,
            self._settings.kafka_events_topic,
            self._settings.kafka_repos_topic,
        )

        try:
            while not self._stop_event.is_set():
                now = time.monotonic()

                if run_events and now >= next_events_at:
                    try:
                        self.collect_events_once()
                    except GitHubAPIError as exc:
                        logger.error("Events collection error: %s", exc)
                    except Exception:
                        logger.exception("Unexpected error during events collection")
                    backoff = self._compute_rate_limit_backoff(self._client.last_rate_limit)
                    wait_events = max(float(self._last_events_poll_interval), backoff)
                    if backoff > 0:
                        logger.warning("GitHub rate limit nearly exhausted; delaying events poll by %.0fs", wait_events)
                    next_events_at = time.monotonic() + wait_events

                if run_repos and not self._stop_event.is_set() and time.monotonic() >= next_repos_at:
                    try:
                        self.collect_repos_once()
                    except GitHubAPIError as exc:
                        logger.error("Hot repos collection error: %s", exc)
                    except Exception:
                        logger.exception("Unexpected error during hot repos collection")
                    backoff = self._compute_rate_limit_backoff(self._client.last_rate_limit)
                    wait_repos = max(float(self._settings.github_repos_poll_interval), backoff)
                    if backoff > 0:
                        logger.warning("GitHub rate limit nearly exhausted; delaying repos poll by %.0fs", wait_repos)
                    next_repos_at = time.monotonic() + wait_repos

                next_wake = min(next_events_at, next_repos_at)
                sleep_seconds = max(0.5, next_wake - time.monotonic())
                self._stop_event.wait(timeout=sleep_seconds)
        finally:
            logger.info("Shutting down GitHub collector; flushing sink...")
            self._sink.close()
            self._client.close()
            logger.info("Collector stopped cleanly. Sink stats=%s", self._sink.stats)
