"""MySQL 8.4 repository layer normalizing daily and periodic tables into one unified schema."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pymysql
from pymysql.cursors import DictCursor

from github_dashboard.config import Settings


class DashboardRepository:
    """Queries MySQL `github_hotlist` tables for real-time and period dashboards."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._timezone = ZoneInfo(settings.timezone)

    def _connect(self) -> pymysql.connections.Connection:
        return pymysql.connect(
            host=self._settings.mysql_host,
            port=self._settings.mysql_port,
            user=self._settings.mysql_user,
            password=self._settings.mysql_password,
            database=self._settings.mysql_database,
            charset="utf8mb4",
            connect_timeout=5,
            read_timeout=10,
            cursorclass=DictCursor,
            ssl={"check_hostname": False} if self._settings.mysql_tls_required and not self._settings.mysql_ssl_ca else None,
            ssl_verify_cert=bool(self._settings.mysql_ssl_ca),
            ssl_verify_identity=bool(self._settings.mysql_ssl_ca),
            ssl_ca=self._settings.mysql_ssl_ca,
            ssl_disabled=not (self._settings.mysql_tls_required or self._settings.mysql_ssl_ca),
        )

    def ping(self) -> bool:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok")
            row = cur.fetchone()
            return bool(row and row.get("ok") == 1)

    def get_pipeline_metrics(self) -> dict[str, Any]:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT stat_date, current_partition, events_received, events_passed,
                       events_duplicate_dropped, dirty_record_count, dedup_hit_rate_pct,
                       updated_at, updated_ts_ms
                FROM ads_flink_pipeline_metrics
                ORDER BY stat_date DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            if not row:
                return {
                    "stat_date": "-",
                    "current_partition": "dt=- / hr=-",
                    "events_received": 0,
                    "events_passed": 0,
                    "events_duplicate_dropped": 0,
                    "dirty_record_count": 0,
                    "dedup_hit_rate_pct": 100.0,
                    "updated_at": "",
                }
            return dict(row)

    def get_daily_dashboard(self, bot_filtered: bool) -> dict[str, Any]:
        bf_int = 1 if bot_filtered else 0
        today = datetime.now(self._timezone).date()
        stat_date = today.isoformat()
        previous_date = (today - timedelta(days=1)).isoformat()
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT stat_date, total_events, human_events, bot_events,
                       star_events, fork_events, engagement_events, code_events,
                       collaboration_events, release_events, other_events,
                       total_heat_score, active_repo_count, avg_ingest_latency_ms,
                       updated_at, updated_ts_ms
                FROM ads_github_daily_overview
                WHERE stat_date IN (%s, %s)
                """,
                (stat_date, previous_date),
            )
            overview_by_date = {str(row["stat_date"]): row for row in cur.fetchall()}
            current_overview = overview_by_date.get(stat_date, {})
            prev_overview = overview_by_date.get(previous_date)

            cur.execute(
                """
                SELECT repo_name, rank_no
                FROM ads_github_daily_ranking
                WHERE stat_date = %s AND bot_filtered = %s
                ORDER BY rank_no ASC
                LIMIT 50
                """,
                (stat_date, 1 - bf_int),
            )
            alt_rank_map = {str(r["repo_name"]): int(r["rank_no"]) for r in cur.fetchall()}

            cur.execute(
                """
                SELECT rank_no, repo_id, repo_name, repo_owner, repo_short_name, repo_url,
                       language, total_heat_score, total_events, star_events, fork_events,
                       pr_events, issue_events, push_events, release_events, total_commits,
                       updated_at
                FROM ads_github_daily_ranking
                WHERE stat_date = %s AND bot_filtered = %s
                ORDER BY rank_no ASC
                LIMIT 15
                """,
                (stat_date, bf_int),
            )
            ranking = [
                {**dict(r), "alt_rank_no": alt_rank_map.get(str(r["repo_name"]))}
                for r in cur.fetchall()
            ]

            cur.execute(
                """
                SELECT bucket_time AS label, total_events, human_events, bot_events,
                       star_events, fork_events, total_heat_score, active_repo_count
                FROM ads_github_daily_trend_5m
                WHERE stat_date = %s
                ORDER BY bucket_time ASC
                """,
                (stat_date,),
            )
            trend = [dict(r) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT rank_no, language, repo_count, total_stars, total_forks, avg_stars_per_day
                FROM ads_github_daily_language_stats
                WHERE stat_date = %s
                ORDER BY rank_no ASC
                LIMIT 6
                """,
                (stat_date,),
            )
            languages = [
                {
                    "rank_no": r["rank_no"],
                    "language": r["language"],
                    "repo_count": r["repo_count"],
                    "total_stars": r["total_stars"],
                    "primary_metric": r["total_stars"],
                    "metric_label": "★",
                    "secondary_metric": r["repo_count"],
                }
                for r in cur.fetchall()
            ]

            cur.execute(
                """
                SELECT rank_no, repo_id, repo_name, repo_url, language, description,
                       stargazers_count, forks_count, fork_to_star_ratio, repo_age_days, stars_per_day
                FROM ads_github_rising_repos
                WHERE stat_date = %s
                ORDER BY rank_no ASC
                LIMIT 5
                """,
                (stat_date,),
            )
            rising_repos = [dict(r) for r in cur.fetchall()]
            desc_map = {str(r["repo_name"]): str(r.get("description") or "") for r in rising_repos}
            for item in ranking:
                if not item.get("description"):
                    item["description"] = desc_map.get(str(item["repo_name"]), "")

            cur.execute(
                """
                SELECT rank_no, topic, repo_count, total_stars
                FROM ads_github_daily_topic_stats
                WHERE stat_date = %s
                ORDER BY rank_no ASC
                LIMIT 8
                """,
                (stat_date,),
            )
            topics = [{**dict(r), "languages": []} for r in cur.fetchall()]

        heat_delta_pct = None
        active_repo_delta_pct = None
        if current_overview and prev_overview:
            prev_heat = float(prev_overview.get("total_heat_score") or 0)
            curr_heat = float(current_overview.get("total_heat_score") or 0)
            if prev_heat > 0:
                heat_delta_pct = round((curr_heat - prev_heat) * 100.0 / prev_heat, 1)
            prev_repos = float(prev_overview.get("active_repo_count") or 0)
            curr_repos = float(current_overview.get("active_repo_count") or 0)
            if prev_repos > 0:
                active_repo_delta_pct = round((curr_repos - prev_repos) * 100.0 / prev_repos, 1)

        return {
            "meta": {
                "period": "daily",
                "period_key": stat_date,
                "period_label": "今日公开事件热榜 Top 15",
                "period_subtitle": "GitHub 公开事件采样 · 每 5 分钟计算 · 00:00 重置",
                "bot_filtered": bot_filtered,
                "updated_at": current_overview.get("updated_at", ""),
            },
            "overview": {
                "total_events": int(current_overview.get("total_events") or 0),
                "human_events": int(current_overview.get("human_events") or 0),
                "bot_events": int(current_overview.get("bot_events") or 0),
                "star_events": int(current_overview.get("star_events") or 0),
                "fork_events": int(current_overview.get("fork_events") or 0),
                "engagement_events": int(current_overview.get("engagement_events") or 0),
                "code_events": int(current_overview.get("code_events") or 0),
                "collaboration_events": int(current_overview.get("collaboration_events") or 0),
                "release_events": int(current_overview.get("release_events") or 0),
                "other_events": int(current_overview.get("other_events") or 0),
                "total_heat_score": float(current_overview.get("total_heat_score") or 0.0),
                "active_repo_count": int(current_overview.get("active_repo_count") or 0),
                "avg_ingest_latency_ms": float(current_overview.get("avg_ingest_latency_ms") or 0.0),
                "heat_delta_pct": heat_delta_pct,
                "active_repo_delta_pct": active_repo_delta_pct,
            },
            "ranking": ranking,
            "trend": trend,
            "languages": languages,
            "rising_repos": rising_repos,
            "topics": topics,
        }

    def get_period_dashboard(self, period_type: str, bot_filtered: bool) -> dict[str, Any]:
        bf_int = 1 if bot_filtered else 0
        period_labels = {
            "WEEK": ("周榜热榜 Top 15", "Spark 4.3.0 ISO 周周期汇总"),
            "MONTH": ("月榜热榜 Top 15", "Spark 4.3.0 自然月周期汇总"),
            "YEAR": ("年榜热榜 Top 15", "Spark 4.3.0 自然年周期汇总"),
        }
        title, subtitle = period_labels.get(period_type, ("周期热榜", "Spark 4.3.0 离线汇总"))

        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT period_key, period_start_date, period_end_date,
                       total_events, human_events, bot_events, star_events, fork_events,
                       engagement_events, code_events, collaboration_events, release_events, other_events,
                       total_heat_score, active_repo_count, unique_actor_count,
                       avg_ingest_latency_ms, computed_at
                FROM ads_github_period_overview
                WHERE period_type = %s
                ORDER BY period_key DESC
                LIMIT 2
                """,
                (period_type,),
            )
            overview_rows = [dict(r) for r in cur.fetchall()]
            overview_row = overview_rows[0] if overview_rows else {}
            prev_overview = overview_rows[1] if len(overview_rows) > 1 else None
            period_key = overview_row.get("period_key")

            ranking: list[dict[str, Any]] = []
            trend: list[dict[str, Any]] = []
            languages: list[dict[str, Any]] = []
            rising_repos: list[dict[str, Any]] = []
            topics: list[dict[str, Any]] = []

            if period_key:
                cur.execute(
                    """
                    SELECT repo_name, rank_no
                    FROM ads_github_period_ranking
                    WHERE period_type = %s AND period_key = %s AND bot_filtered = %s
                    ORDER BY rank_no ASC
                    LIMIT 50
                    """,
                    (period_type, period_key, 1 - bf_int),
                )
                alt_rank_map = {str(r["repo_name"]): int(r["rank_no"]) for r in cur.fetchall()}

                cur.execute(
                    """
                    SELECT rank_no, repo_id, repo_name, repo_owner, repo_short_name, repo_url,
                           language, description, topics_csv, latest_stars, latest_forks,
                           total_heat_score, total_events, star_events, fork_events,
                           pr_events, issue_events, push_events, release_events, total_commits,
                           unique_actors, active_days, computed_at AS updated_at
                    FROM ads_github_period_ranking
                    WHERE period_type = %s AND period_key = %s AND bot_filtered = %s
                    ORDER BY rank_no ASC
                    LIMIT 15
                    """,
                    (period_type, period_key, bf_int),
                )
                ranking = [
                    {**dict(r), "alt_rank_no": alt_rank_map.get(str(r["repo_name"]))}
                    for r in cur.fetchall()
                ]
                topic_langs: dict[str, set[str]] = {}
                for row in ranking:
                    lang = str(row.get("language") or "").strip()
                    if not lang or lang == "Unknown":
                        continue
                    for tag in str(row.get("topics_csv") or "").split(","):
                        t = tag.strip().lower()
                        if t:
                            topic_langs.setdefault(t, set()).add(lang)

                cur.execute(
                    """
                    SELECT stat_date AS label, total_events, human_events, bot_events,
                           star_events, fork_events, total_heat_score, active_repo_count
                    FROM ads_github_period_daily_trend
                    WHERE period_type = %s AND period_key = %s
                    ORDER BY stat_date ASC
                    """,
                    (period_type, period_key),
                )
                trend = [dict(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT rank_no, language, repo_count, total_events, total_heat_score, heat_share_pct
                    FROM ads_github_period_language_stats
                    WHERE period_type = %s AND period_key = %s AND bot_filtered = %s
                    ORDER BY rank_no ASC
                    LIMIT 6
                    """,
                    (period_type, period_key, bf_int),
                )
                languages = [
                    {
                        "rank_no": r["rank_no"],
                        "language": r["language"],
                        "repo_count": r["repo_count"],
                        "primary_metric": r["total_heat_score"],
                        "metric_label": "热度",
                        "secondary_metric": r["repo_count"],
                        "heat_share_pct": r["heat_share_pct"],
                    }
                    for r in cur.fetchall()
                ]

                cur.execute(
                    """
                    SELECT rank_no, repo_id, repo_name, repo_url, language, description,
                           stargazers_count, forks_count, fork_to_star_ratio, repo_age_days, stars_per_day
                    FROM ads_github_period_rising_repos
                    WHERE period_type = %s AND period_key = %s
                    ORDER BY rank_no ASC
                    LIMIT 5
                    """,
                    (period_type, period_key),
                )
                rising_repos = [dict(r) for r in cur.fetchall()]

                cur.execute(
                    """
                    SELECT rank_no, topic, repo_count, total_stars
                    FROM ads_github_period_topic_stats
                    WHERE period_type = %s AND period_key = %s
                    ORDER BY rank_no ASC
                    LIMIT 8
                    """,
                    (period_type, period_key),
                )
                topics = [
                    {
                        **dict(r),
                        "languages": sorted(topic_langs.get(str(r["topic"]).strip().lower(), set())),
                    }
                    for r in cur.fetchall()
                ]

        heat_delta_pct = None
        active_repo_delta_pct = None
        if overview_row and prev_overview:
            prev_heat = float(prev_overview.get("total_heat_score") or 0)
            curr_heat = float(overview_row.get("total_heat_score") or 0)
            if prev_heat > 0:
                heat_delta_pct = round((curr_heat - prev_heat) * 100.0 / prev_heat, 1)
            prev_repos = float(prev_overview.get("active_repo_count") or 0)
            curr_repos = float(overview_row.get("active_repo_count") or 0)
            if prev_repos > 0:
                active_repo_delta_pct = round((curr_repos - prev_repos) * 100.0 / prev_repos, 1)

        return {
            "meta": {
                "period": period_type.lower() + "ly" if period_type != "YEAR" else "yearly",
                "period_key": period_key or "-",
                "period_label": f"{title} ({period_key})" if period_key else title,
                "period_subtitle": subtitle,
                "bot_filtered": bot_filtered,
                "updated_at": overview_row.get("computed_at", ""),
            },
            "overview": {
                "total_events": int(overview_row.get("total_events") or 0),
                "human_events": int(overview_row.get("human_events") or 0),
                "bot_events": int(overview_row.get("bot_events") or 0),
                "star_events": int(overview_row.get("star_events") or 0),
                "fork_events": int(overview_row.get("fork_events") or 0),
                "engagement_events": int(overview_row.get("engagement_events") or 0),
                "code_events": int(overview_row.get("code_events") or 0),
                "collaboration_events": int(overview_row.get("collaboration_events") or 0),
                "release_events": int(overview_row.get("release_events") or 0),
                "other_events": int(overview_row.get("other_events") or 0),
                "total_heat_score": float(overview_row.get("total_heat_score") or 0.0),
                "active_repo_count": int(overview_row.get("active_repo_count") or 0),
                "avg_ingest_latency_ms": float(overview_row.get("avg_ingest_latency_ms") or 0.0),
                "heat_delta_pct": heat_delta_pct,
                "active_repo_delta_pct": active_repo_delta_pct,
            },
            "ranking": ranking,
            "trend": trend,
            "languages": languages,
            "rising_repos": rising_repos,
            "topics": topics,
        }
