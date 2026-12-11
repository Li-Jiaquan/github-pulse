"""Kafka producer sink and local dry-run sink."""

from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path
from typing import Any, Protocol

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from github_collector.config import Settings

logger = logging.getLogger(__name__)


class MessageSink(Protocol):
    """Abstract destination for collected GitHub messages."""

    def send(self, topic: str, key: str, value: bytes) -> None:
        """Enqueue a message for delivery."""

    def flush(self, timeout: float = 10.0) -> int:
        """Return the number of failed or still pending messages since the last flush."""

    def close(self) -> None:
        """Flush and release underlying resources."""

    @property
    def stats(self) -> dict[str, int]:
        """Return delivery statistics."""


class KafkaSink:
    """Thread-safe confluent-kafka Producer wrapper with delivery tracking."""

    def __init__(self, settings: Settings) -> None:
        if settings.kafka_acks.strip() == "0":
            raise ValueError("Kafka acknowledgments must be enabled for delivery tracking")
        conf: dict[str, Any] = {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": settings.kafka_client_id,
            "acks": settings.kafka_acks,
            "enable.idempotence": settings.kafka_enable_idempotence,
            "compression.type": settings.kafka_compression_type,
            "linger.ms": settings.kafka_linger_ms,
            "batch.size": settings.kafka_batch_size,
            "retries": 5,
            "retry.backoff.ms": 200,
            "message.timeout.ms": 30_000,
        }

        protocol = settings.kafka_security_protocol.upper()
        if protocol != "PLAINTEXT":
            conf["security.protocol"] = protocol
            if settings.kafka_sasl_mechanism:
                conf["sasl.mechanism"] = settings.kafka_sasl_mechanism
            if settings.kafka_sasl_username is not None:
                conf["sasl.username"] = settings.kafka_sasl_username
            if settings.kafka_sasl_password is not None:
                conf["sasl.password"] = settings.kafka_sasl_password

        self._producer = Producer(conf)
        self._delivered_count = 0
        self._failed_count = 0
        self._enqueued_since_poll = 0
        self._reported_failures = 0

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self._failed_count += 1
            logger.error(
                "Kafka delivery failed for topic=%s key=%s: %s",
                msg.topic(),
                msg.key().decode("utf-8", errors="replace") if msg.key() else None,
                err,
            )
            return
        self._delivered_count += 1

    def send(self, topic: str, key: str, value: bytes) -> None:
        """Produce a UTF-8 JSON message to Kafka, handling local buffer backpressure."""
        encoded_key = key.encode("utf-8") if key else None
        try:
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=value,
                on_delivery=self._on_delivery,
            )
        except BufferError:
            logger.warning("Kafka producer local queue full; polling 0.5s before retrying")
            self._producer.poll(0.5)
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=value,
                on_delivery=self._on_delivery,
            )
        except KafkaException as exc:
            self._failed_count += 1
            raise RuntimeError(f"Failed to produce message to Kafka topic '{topic}': {exc}") from exc

        self._enqueued_since_poll += 1
        if self._enqueued_since_poll >= 50:
            self._producer.poll(0)
            self._enqueued_since_poll = 0

    def flush(self, timeout: float = 10.0) -> int:
        """Flush buffered messages to Kafka."""
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.warning("Kafka flush timed out with %d message(s) still in queue", remaining)
        failures = self._failed_count - self._reported_failures
        self._reported_failures = self._failed_count
        return remaining + failures

    def close(self) -> None:
        """Flush all pending messages before shutdown."""
        self.flush(timeout=15.0)

    @property
    def stats(self) -> dict[str, int]:
        return {
            "delivered": self._delivered_count,
            "failed": self._failed_count,
        }


class DryRunSink:
    """Local sink for testing without a Kafka broker; optionally dumps JSONL records."""

    def __init__(self, dump_file: str | Path | None = None, sample_limit: int = 2) -> None:
        self._dump_path = Path(dump_file) if dump_file else None
        self._sample_limit = sample_limit
        self._topic_counts: Counter[str] = Counter()
        self._samples_logged: Counter[str] = Counter()
        self._file_handle = None
        if self._dump_path is not None:
            self._dump_path.parent.mkdir(parents=True, exist_ok=True)
            self._file_handle = self._dump_path.open("a", encoding="utf-8")

    def send(self, topic: str, key: str, value: bytes) -> None:
        self._topic_counts[topic] += 1
        decoded_text = value.decode("utf-8")

        if self._samples_logged[topic] < self._sample_limit:
            self._samples_logged[topic] += 1
            logger.info("[DRY-RUN] sample topic=%s key=%s payload=%s", topic, key, decoded_text[:280])

        if self._file_handle is not None:
            record = {
                "topic": topic,
                "key": key,
                "payload": json.loads(decoded_text),
            }
            self._file_handle.write(json.dumps(record, ensure_ascii=False) + "\n")

    def flush(self, timeout: float = 10.0) -> int:
        if self._file_handle is not None:
            self._file_handle.flush()
        return 0

    def close(self) -> None:
        if self._file_handle is not None:
            self._file_handle.flush()
            self._file_handle.close()
            self._file_handle = None

    @property
    def topic_counts(self) -> dict[str, int]:
        return dict(self._topic_counts)

    @property
    def stats(self) -> dict[str, int]:
        total = sum(self._topic_counts.values())
        return {
            "delivered": total,
            "failed": 0,
        }
