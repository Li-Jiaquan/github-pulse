"""FastAPI endpoint tests for the GitHub Pulse dashboard."""

from __future__ import annotations

from fastapi.testclient import TestClient

from github_dashboard import app as app_module


def test_health_endpoint(monkeypatch) -> None:
    monkeypatch.setattr(app_module.repo, "ping", lambda: True)
    monkeypatch.setattr(
        app_module,
        "fetch_flink_status",
        lambda _url: {"status": "HEALTHY", "completed_checkpoints": 12, "job_state": "RUNNING"},
    )

    client = TestClient(app_module.app)
    resp = client.get("/api/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["mysql_ok"] is True
    assert body["flink"]["completed_checkpoints"] == 12


def test_dashboard_daily_and_weekly(monkeypatch) -> None:
    monkeypatch.setattr(
        app_module.repo,
        "get_daily_dashboard",
        lambda bf: {
            "meta": {"period": "daily", "bot_filtered": bf},
            "overview": {"total_events": 100},
            "ranking": [],
            "trend": [],
            "languages": [],
            "rising_repos": [],
            "topics": [],
        },
    )
    monkeypatch.setattr(
        app_module.repo,
        "get_period_dashboard",
        lambda pt, bf: {
            "meta": {"period": pt.lower(), "bot_filtered": bf},
            "overview": {"total_events": 500},
            "ranking": [],
            "trend": [],
            "languages": [],
            "rising_repos": [],
            "topics": [],
        },
    )
    monkeypatch.setattr(
        app_module.repo,
        "get_pipeline_metrics",
        lambda: {"current_partition": "dt=2026-12-07 / hr=23", "dedup_hit_rate_pct": 99.5, "dirty_record_count": 0},
    )
    monkeypatch.setattr(app_module, "fetch_flink_status", lambda _url: {"status": "HEALTHY", "completed_checkpoints": 5})

    client = TestClient(app_module.app)

    r1 = client.get("/api/dashboard?period=daily&bot_filtered=1")
    assert r1.status_code == 200
    assert r1.json()["overview"]["total_events"] == 100
    assert r1.json()["pipeline"]["flink"]["completed_checkpoints"] == 5

    r2 = client.get("/api/dashboard?period=weekly&bot_filtered=0")
    assert r2.status_code == 200
    assert r2.json()["meta"]["bot_filtered"] is False

    r_bad = client.get("/api/dashboard?period=invalid")
    assert r_bad.status_code == 422


def test_demo_mode(monkeypatch) -> None:
    monkeypatch.setattr(app_module.settings, "demo_mode", True)
    client = TestClient(app_module.app)

    h = client.get("/api/health")
    assert h.status_code == 200
    assert h.json()["demo_mode"] is True

    d = client.get("/api/dashboard?period=weekly&bot_filtered=1")
    assert d.status_code == 200
    body = d.json()
    assert body["meta"]["demo_mode"] is True
    assert len(body["ranking"]) == 10
    assert body["pipeline"]["flink"]["status"] == "HEALTHY"
