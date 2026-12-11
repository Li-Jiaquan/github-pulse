"""Orchestrator for continuous GitHub events and hot-repo snapshot collection."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
from typing import Literal

from github_collector.config import Settings
from github_collector.dedup import BoundedEventDeduplicator
from github_collector.github_client import GitHubAPIError, GitHubClient, RateLimitInfo
from github_collector.kafka_sink import MessageSink
from github_collector.schemas import GitHubEventRecord

logger = logging.getLogger(__name__)

CollectorMode = Literal["all", "events", "repos"]


class DeliveryError(RuntimeError):
    """A batch still needs to be delivered to its destination."""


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
        self._dedup = (
            deduplicator if deduplicator is not None
            else BoundedEventDeduplicator(max_size=settings.github_dedup_capacity)
        )
        self._outbox = settings.github_events_outbox_path
        self._pending_events: list[GitHubEventRecord] = []
        self._pending_etag: str | None = None
        if self._outbox is not None and self._outbox.exists():
            saved = json.loads(self._outbox.read_text(encoding="utf-8"))
            self._pending_events = [GitHubEventRecord.model_validate(record) for record in saved["events"]]
            self._pending_etag = saved["etag"]
        self._stop_event = stop_event or threading.Event()
        self._last_events_poll_interval = settings.github_events_poll_interval

    @property
    def last_events_poll_interval(self) -> int:
        return self._last_events_poll_interval

    def collect_events_once(self) -> int:
        """Fetch public events, deduplicate by event_id, and send new events to Kafka."""
        if self._pending_events:
            return self._deliver_pending_events()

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

        batch: dict[str, GitHubEventRecord] = {}
        for record in reversed(result.events):
            if not self._dedup.contains(record.event_id):
                batch.setdefault(record.event_id, record)

        events = list(batch.values())
        if events:
            self._save_outbox(events, result.etag)
            self._pending_events = events
            self._pending_etag = result.etag
            new_count = self._deliver_pending_events()
        else:
            self._client.acknowledge_events(result.etag)
            new_count = 0
        dup_count = len(result.events) - new_count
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

    def _save_outbox(self, events: list[GitHubEventRecord], etag: str | None) -> None:
        if self._outbox is None:
            return
        self._outbox.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self._outbox.parent, delete=False
        ) as pending:
            temp_path = pending.name
            try:
                json.dump({"events": [record.model_dump() for record in events], "etag": etag}, pending)
                pending.flush()
                os.fsync(pending.fileno())
            except BaseException:
                pending.close()
                os.unlink(temp_path)
                raise
        try:
            os.replace(temp_path, self._outbox)
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

    def _deliver_pending_events(self) -> int:
        for record in self._pending_events:
            self._sink.send(
                topic=self._settings.kafka_events_topic,
                key=record.repo_name,
                value=record.to_kafka_json(),
            )
        self._confirm_delivery()
        if self._outbox is not None:
            self._outbox.unlink(missing_ok=True)
        for record in self._pending_events:
            self._dedup.add(record.event_id)
        self._client.acknowledge_events(self._pending_etag)
        sent = len(self._pending_events)
        self._pending_events = []
        self._pending_etag = None
        return sent

    def _confirm_delivery(self) -> None:
        undelivered = self._sink.flush(timeout=35.0)
        if undelivered:
            raise DeliveryError(f"{undelivered} messages failed delivery or are still pending")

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
            self._confirm_delivery()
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
                    except DeliveryError as exc:
                        logger.error("Keeping GitHub events for retry: %s", exc)
                    except GitHubAPIError as exc:
                        logger.error("Events collection error: %s", exc)
                    except Exception:
                        logger.exception("Unexpected error during events collection")
                    backoff = 0.0 if self._pending_events else self._compute_rate_limit_backoff(self._client.last_rate_limit)
                    wait_events = max(float(self._last_events_poll_interval), backoff)
                    if backoff > 0:
                        logger.warning("GitHub rate limit nearly exhausted; delaying events poll by %.0fs", wait_events)
                    next_events_at = time.monotonic() + (5.0 if self._pending_events else wait_events)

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
