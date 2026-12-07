"""CLI entrypoint for the GitHub API to Kafka collector."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from collections.abc import Sequence

from github_collector.collector import CollectorMode, GitHubCollector
from github_collector.config import Settings
from github_collector.github_client import GitHubClient
from github_collector.kafka_sink import DryRunSink, KafkaSink, MessageSink


def _configure_logging(level: str) -> None:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    if hasattr(sys.stderr, "reconfigure"):
        try:
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="github-collector",
        description="Real-time GitHub API to Kafka collector for trending/hot-list big data pipelines.",
    )
    parser.add_argument(
        "--mode",
        choices=["all", "events", "repos"],
        default="all",
        help="Collection mode: 'events' (public event stream), 'repos' (hot repo snapshots), or 'all' (default).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single collection pass and exit instead of polling continuously.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Do not connect to Kafka; log sample payloads and count messages locally.",
    )
    parser.add_argument(
        "--dump-file",
        default=None,
        help="Optional UTF-8 JSONL output path when running with --dry-run.",
    )
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default=None,
        help="Override LOG_LEVEL from .env/environment.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    settings = Settings()
    effective_level = args.log_level or settings.log_level
    _configure_logging(effective_level)
    logger = logging.getLogger(__name__)

    if args.dump_file and not args.dry_run:
        logger.warning("--dump-file is only used in --dry-run mode; ignoring --dump-file.")

    if not settings.github_token:
        logger.warning(
            "GITHUB_TOKEN is not set. Unauthenticated GitHub API rate limit is 60 req/hour; "
            "configure GITHUB_TOKEN in .env for 5000 req/hour."
        )

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        sig_name = signal.Signals(signum).name
        logger.info("Received %s, initiating graceful shutdown...", sig_name)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    sink: MessageSink
    if args.dry_run:
        sink = DryRunSink(dump_file=args.dump_file)
        logger.info("Running in DRY-RUN mode (Kafka disabled, dump_file=%s)", args.dump_file)
    else:
        sink = KafkaSink(settings)
        logger.info("Kafka sink initialized (bootstrap=%s)", settings.kafka_bootstrap_servers)

    client = GitHubClient(settings, stop_event=stop_event)
    collector = GitHubCollector(settings, client, sink, stop_event=stop_event)
    mode: CollectorMode = args.mode

    try:
        if args.once:
            summary = collector.run_once(mode=mode)
            logger.info("Single collection run finished: %s, sink_stats=%s", summary, sink.stats)
            return 0
        collector.run_forever(mode=mode)
        return 0
    except KeyboardInterrupt:
        stop_event.set()
        return 0
    except Exception:
        logger.exception("Fatal error in github-collector")
        return 1
