"""FastAPI application serving the GitHub HotList visualization dashboard."""

from __future__ import annotations

import logging
from pathlib import Path
from time import time
from typing import Literal

import uvicorn
from fastapi import FastAPI, Query, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
import pymysql

from github_dashboard.config import Settings
from github_dashboard.db import DashboardRepository
from github_dashboard.demo_data import build_demo_dashboard
from github_dashboard.flink_api import fetch_flink_status

BASE_DIR = Path(__file__).resolve().parents[2]
STATIC_DIR = BASE_DIR / "static"

logger = logging.getLogger(__name__)
PIPELINE_MAX_AGE_MS = 15 * 60 * 1000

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
def health(response: Response) -> dict:
    if settings.demo_mode:
        return {
            "status": "ok",
            "demo_mode": True,
            "mysql_ok": False,
            "flink": {"status": "HEALTHY", "completed_checkpoints": 42, "job_state": "DEMO"},
        }

    mysql_ok = False
    latest_update_ms = 0
    try:
        pipeline = repo.get_pipeline_metrics()
        mysql_ok = True
        latest_update_ms = int(pipeline.get("updated_ts_ms") or 0)
    except Exception:
        logger.exception("Could not read pipeline metrics from MySQL")

    flink = fetch_flink_status(settings.flink_rest_url)
    data_fresh = 0 <= time() * 1000 - latest_update_ms <= PIPELINE_MAX_AGE_MS
    ready = mysql_ok and data_fresh and flink["status"] == "HEALTHY"
    response.status_code = 200 if ready else 503
    return {
        "status": "ok" if ready else "degraded",
        "mysql_ok": mysql_ok,
        "pipeline_data_fresh": data_fresh,
        "pipeline_updated_ts_ms": latest_update_ms,
        "flink": flink,
    }


@app.get("/api/dashboard")
def get_dashboard(
    period: Literal["daily", "weekly", "monthly", "yearly"] = Query(default="daily"),
    bot_filtered: int = Query(default=1, ge=0, le=1),
) -> dict:
    bf = bot_filtered == 1
    if settings.demo_mode:
        data = build_demo_dashboard(period, bf, settings.flink_ui_url, settings.hdfs_ui_url)
        data["meta"]["timezone"] = settings.timezone
        return data

    try:
        if period == "daily":
            data = repo.get_daily_dashboard(bf)
        else:
            data = repo.get_period_dashboard(PERIOD_MAP[period], bf)

        data["meta"]["timezone"] = settings.timezone
        pipeline = repo.get_pipeline_metrics()
    except pymysql.MySQLError:
        logger.warning("MySQL unavailable while serving /api/dashboard", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"detail": "Database unavailable", "mysql_ok": False},
        )

    flink = fetch_flink_status(settings.flink_rest_url)
    data["pipeline"] = {
        **pipeline,
        "flink": flink,
        "flink_ui_url": settings.flink_ui_url,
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
