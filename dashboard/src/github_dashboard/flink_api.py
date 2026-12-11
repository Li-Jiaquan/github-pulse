"""Flink job and checkpoint readiness for the dashboard."""

from __future__ import annotations

import logging
from time import time
from typing import Any

import httpx

logger = logging.getLogger(__name__)
JOB_NAME = "GitHub-HotList-Flink-Cleaning-Job"
CHECKPOINT_MAX_AGE_MS = 5 * 60 * 1000


def fetch_flink_status(flink_rest_url: str) -> dict[str, Any]:
    base = flink_rest_url.rstrip("/")
    result: dict[str, Any] = {
        "status": "UNREACHABLE",
        "job_state": "UNREACHABLE",
        "completed_checkpoints": 0,
        "failed_checkpoints": 0,
    }
    try:
        with httpx.Client(timeout=2.5) as client:
            overview = client.get(f"{base}/jobs/overview")
            overview.raise_for_status()
            jobs = [job for job in overview.json()["jobs"] if job.get("name") == JOB_NAME]
            if not jobs:
                return {**result, "status": "NO_JOBS", "job_state": "IDLE"}
            job = max(jobs, key=lambda item: (item["state"] == "RUNNING", item.get("start-time", 0)))
            job_id = job["jid"]
            state = job["state"]
            tasks = job.get("tasks") or {}
            result.update(
                status=state, job_state=state, job_id=job_id, job_name=JOB_NAME,
                running_tasks=int(tasks.get("running") or 0),
                total_tasks=int(tasks.get("total") or 0),
            )
            if state != "RUNNING":
                return result

            result["status"] = "CHECKPOINT_UNAVAILABLE"
            response = client.get(f"{base}/jobs/{job_id}/checkpoints")
            response.raise_for_status()
            checkpoints = response.json()
            counts = checkpoints.get("counts") or {}
            latest = (checkpoints.get("latest") or {}).get("completed") or {}
            completed_at_ms = int(latest.get("latest_ack_timestamp") or 0)
            fresh = 0 <= time() * 1000 - completed_at_ms <= CHECKPOINT_MAX_AGE_MS
            result.update(
                status="HEALTHY" if fresh else "CHECKPOINT_STALE",
                latest_checkpoint_ts_ms=completed_at_ms,
                completed_checkpoints=int(counts.get("completed") or 0),
                failed_checkpoints=int(counts.get("failed") or 0),
            )
    except (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError):
        logger.warning("Could not read Flink readiness from its REST API", exc_info=True)
    return result
