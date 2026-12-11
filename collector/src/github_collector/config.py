"""Configuration management using pydantic-settings."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # GitHub API settings
    github_token: str | None = None
    github_api_base: str = "https://api.github.com"
    github_timeout_seconds: float = Field(default=15.0, gt=0)
    github_events_per_page: int = Field(default=100, ge=1, le=100)
    github_events_max_pages: int = Field(default=3, ge=1, le=10)
    github_events_poll_interval: int = Field(default=60, ge=1)
    github_respect_poll_interval: bool = True
    github_repos_poll_interval: int = Field(default=300, ge=10)
    github_repos_per_page: int = Field(default=30, ge=1, le=100)
    github_repo_presets: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["daily_rising", "weekly_rising", "active_hot"]
    )
    github_events_outbox_path: Path | None = None
    github_dedup_capacity: int = Field(default=20000, ge=100)

    # Kafka settings
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_events_topic: str = "github-events"
    kafka_repos_topic: str = "github-hot-repos"
    kafka_client_id: str = "github-hotlist-collector"
    kafka_acks: str = "all"
    kafka_enable_idempotence: bool = True
    kafka_compression_type: Literal["none", "gzip", "snappy", "lz4", "zstd"] = "gzip"
    kafka_linger_ms: int = Field(default=100, ge=0)
    kafka_batch_size: int = Field(default=65536, ge=1024)
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: str | None = None
    kafka_sasl_username: str | None = None
    kafka_sasl_password: str | None = None

    # Runtime settings
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @field_validator(
        "github_token", "github_events_outbox_path", "kafka_sasl_mechanism",
        "kafka_sasl_username", "kafka_sasl_password", mode="before",
    )
    @classmethod
    def _empty_str_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("github_repo_presets", mode="before")
    @classmethod
    def _parse_repo_presets(cls, value: Any) -> list[str]:
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return []
            if text.startswith("["):
                parsed = json.loads(text)
                if isinstance(parsed, list):
                    return [str(item).strip() for item in parsed if str(item).strip()]
            return [part.strip() for part in text.split(",") if part.strip()]
        raise ValueError("github_repo_presets must be a list or comma-separated string")
