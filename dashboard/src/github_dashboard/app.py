"""FastAPI application serving the GitHub HotList visualization dashboard."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import uvicorn
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from github_dashboard.config import Settings
from github_dashboard.db import DashboardRepository
from github_dashboard.demo_data import build_demo_dashboard
from github_dashboard.flink_api import fetch_flink_status

BASE_DIR = Path(__file__).resolve().parents[2]
STATIC_DIR = BASE_DIR / "static"

settings = Settings()
repo = DashboardRepository(settings)

app = FastAPI(title="GitHub Pulse Dashboard API", version="0.1.0")
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

PERIOD_MAP = {
    "weekly": "WEEK",
    "monthly": "MONTH",
    "yearly": "YEAR",
}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/api/health")
def health() -> dict:
    if settings.demo_mode:
        return {
            "status": "ok",
            "demo_mode": True,
            "mysql_ok": False,
            "flink": {"status": "HEALTHY", "completed_checkpoints": 42, "job_state": "DEMO"},
        }

    mysql_ok = False
    mysql_error = None
    try:
        mysql_ok = repo.ping()
    except Exception as exc:
        mysql_error = str(exc)

    flink = fetch_flink_status(settings.flink_rest_url)
    return {
        "status": "ok" if mysql_ok else "degraded",
        "mysql_ok": mysql_ok,
        "mysql_error": mysql_error,
        "flink": flink,
    }


@app.get("/api/dashboard")
def get_dashboard(
    period: Literal["daily", "weekly", "monthly", "yearly"] = Query(default="daily"),
    bot_filtered: int = Query(default=1, ge=0, le=1),
) -> dict:
    bf = bot_filtered == 1
    if settings.demo_mode:
        return build_demo_dashboard(period, bf, settings.flink_rest_url, settings.hdfs_ui_url)

    if period == "daily":
        data = repo.get_daily_dashboard(bf)
    else:
        data = repo.get_period_dashboard(PERIOD_MAP[period], bf)

    pipeline = repo.get_pipeline_metrics()
    flink = fetch_flink_status(settings.flink_rest_url)
    data["pipeline"] = {
        **pipeline,
        "flink": flink,
        "flink_ui_url": settings.flink_rest_url,
        "hdfs_ui_url": settings.hdfs_ui_url,
    }
    return data


def run() -> None:
    uvicorn.run(
        "github_dashboard.app:app",
        host=settings.dashboard_host,
        port=settings.dashboard_port,
        reload=False,
    )
