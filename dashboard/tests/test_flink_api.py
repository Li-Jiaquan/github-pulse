import httpx
import pytest

from github_dashboard import flink_api


@pytest.mark.parametrize(("age_ms", "status"), [(1000, "HEALTHY"), (360_000, "CHECKPOINT_STALE")])
def test_running_flink_requires_a_recent_successful_checkpoint(monkeypatch, age_ms, status) -> None:
    now = 1_800_000_000
    monkeypatch.setattr(flink_api, "time", lambda: now)

    def handler(request):
        if request.url.path == "/jobs/overview":
            return httpx.Response(200, json={"jobs": [
                {"jid": "unrelated", "name": "Another job", "state": "RUNNING"},
                {"jid": "pulse", "name": flink_api.JOB_NAME, "state": "RUNNING"},
            ]})
        assert request.url.path == "/jobs/pulse/checkpoints"
        return httpx.Response(200, json={
            "counts": {"completed": 7, "failed": 1},
            "latest": {"completed": {"latest_ack_timestamp": now * 1000 - age_ms}},
        })

    client = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(flink_api.httpx, "Client", lambda **kwargs: client)
    result = flink_api.fetch_flink_status("http://flink")
    assert result["status"] == status
    assert result["completed_checkpoints"] == 7
