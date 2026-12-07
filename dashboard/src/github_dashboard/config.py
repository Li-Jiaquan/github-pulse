"""Configuration settings loaded from `.env` and environment variables."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    mysql_host: str = "localhost"
    mysql_port: int = 3306
    mysql_database: str = "github_hotlist"
    mysql_user: str = "hotlist"
    mysql_password: str = ""

    flink_rest_url: str = "http://localhost:8081"
    hdfs_ui_url: str = "http://localhost:9870"

    demo_mode: bool = False
    dashboard_host: str = "0.0.0.0"
    dashboard_port: int = 8000
