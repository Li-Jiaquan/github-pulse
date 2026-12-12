from contextlib import nullcontext
from datetime import datetime
from zoneinfo import ZoneInfo

from github_dashboard import db
from github_dashboard.config import Settings


def test_daily_cards_use_todays_partition_immediately_after_midnight(monkeypatch) -> None:
    class AfterMidnight(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 10, 0, 2, tzinfo=ZoneInfo("Asia/Shanghai")).astimezone(tz)

    queries = []

    class Cursor:
        def execute(self, sql, parameters):
            queries.append((" ".join(sql.split()), parameters))

        def fetchall(self):
            if "FROM ads_github_daily_overview" in queries[-1][0]:
                return [{"stat_date": "2026-12-09", "total_events": 92, "total_heat_score": 5}]
            return []

    class Connection:
        def cursor(self):
            return nullcontext(Cursor())

    repo = db.DashboardRepository(Settings(timezone="Asia/Shanghai"))
    monkeypatch.setattr(db, "datetime", AfterMidnight)
    monkeypatch.setattr(repo, "_connect", lambda: nullcontext(Connection()))

    result = repo.get_daily_dashboard(True)
    assert result["meta"]["period_key"] == "2026-12-10"
    assert result["overview"]["total_events"] == 0
    assert result["overview"]["heat_delta_pct"] is None
    assert queries[0][1] == ("2026-12-10", "2026-12-09")
    assert len(queries) == 7
    assert all("WHERE stat_date = %s" in sql and params[0] == "2026-12-10"
               for sql, params in queries[1:])
