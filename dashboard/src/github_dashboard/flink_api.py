"""Lightweight Flink 2.3.1 REST API client for Checkpoint & Job health telemetry."""

from __future__ import annotations

from typing import Any

import httpx


def fetch_flink_status(flink_rest_url: str) -> dict[str, Any]:
    """Query Flink `/jobs/overview` and `/jobs/{jid}/checkpoints`."""
    base = flink_rest_url.rstrip("/")
    try:
        with httpx.Client(timeout=2.5) as client:
            overview_resp = client.get(f"{base}/jobs/overview")
            overview_resp.raise_for_status()
            jobs = overview_resp.json().get("jobs", [])
            if not jobs:
                return {"status": "NO_JOBS", "job_state": "IDLE", "completed_checkpoints": 0, "failed_checkpoints": 0}

            target = next(
                (j for j in jobs if j.get("state") == "RUNNING" and "GitHub" in str(j.get("name", ""))),
                next((j for j in jobs if j.get("state") == "RUNNING"), jobs[0]),
            )
            jid = target["jid"]
            tasks = target.get("tasks") or {}

            ckpt_completed = 0
            ckpt_failed = 0
            try:
                ckpt_resp = client.get(f"{base}/jobs/{jid}/checkpoints")
                if ckpt_resp.status_code == 200:
                    counts = ckpt_resp.json().get("counts") or {}
                    ckpt_completed = int(counts.get("completed") or 0)
                    ckpt_failed = int(counts.get("failed") or 0)
            except Exception:
                pass

            return {
                "status": "HEALTHY" if target.get("state") == "RUNNING" else str(target.get("state", "UNKNOWN")),
                "job_id": jid,
                "job_name": target.get("name", ""),
                "job_state": target.get("state", "UNKNOWN"),
                "running_tasks": int(tasks.get("running") or 0),
                "total_tasks": int(tasks.get("total") or 0),
                "completed_checkpoints": ckpt_completed,
                "failed_checkpoints": ckpt_failed,
            }
    except Exception as exc:
        return {
            "status": "UNREACHABLE",
            "job_state": "UNREACHABLE",
            "completed_checkpoints": 0,
            "failed_checkpoints": 0,
            "error": str(exc),
        }
