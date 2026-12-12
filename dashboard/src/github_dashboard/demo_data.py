"""Built-in sample data for `DEMO_MODE=true` so anyone can preview the dashboard in 30 seconds."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def build_demo_dashboard(period: str, bot_filtered: bool, flink_ui_url: str, hdfs_ui_url: str) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    scale = {"daily": 1.0, "weekly": 6.2, "monthly": 24.5, "yearly": 180.0}.get(period, 1.0)
    bot_mult = 1.0 if bot_filtered else 1.15

    labels = {
        "daily": ("今日实时热榜 Top 15 (演示数据)", "GitHub 公开事件采样示例 · 00:00 重置", "2026-12-07"),
        "weekly": ("周榜热榜 Top 15 (演示数据)", "Spark 4.3.0 ISO 周周期汇总", "2026-W50"),
        "monthly": ("月榜热榜 Top 15 (演示数据)", "Spark 4.3.0 自然月周期汇总", "2026-12"),
        "yearly": ("年榜热榜 Top 15 (演示数据)", "Spark 4.3.0 自然年周期汇总", "2026"),
    }
    title, subtitle, period_key = labels[period]

    base_repos = [
        ("deepseek-ai/DeepSeek-R1", "Python", 9842.0, 1842, 312, 148),
        ("apache/flink", "Java", 8419.0, 1204, 284, 216),
        ("astral-sh/uv", "Rust", 7951.0, 1118, 142, 134),
        ("vercel/next.js", "TypeScript", 7234.0, 942, 198, 189),
        ("ollama/ollama", "Go", 6890.0, 885, 164, 112),
        ("rust-lang/rust", "Rust", 6124.0, 612, 129, 245),
        ("langchain-ai/langgraph", "Python", 5781.0, 584, 118, 96),
        ("vllm-project/vllm", "Python", 5342.0, 540, 104, 128),
        ("zed-industries/zed", "Rust", 4891.0, 492, 68, 104),
        ("modelcontextprotocol/servers", "TypeScript", 4518.0, 468, 92, 84),
    ]

    ranking = [
        {
            "rank_no": idx,
            "alt_rank_no": max(1, min(len(base_repos), idx + (1 if idx in (2, 4, 6) else -1 if idx in (3, 5, 7) else 0))),
            "repo_id": 1000 + idx,
            "repo_name": name,
            "repo_owner": name.split("/")[0],
            "repo_short_name": name.split("/")[1],
            "repo_url": f"https://github.com/{name}",
            "language": lang,
            "description": f"{lang} 开源热门项目 · 实时事件流高活跃仓库",
            "total_heat_score": round(score * scale * bot_mult, 1),
            "total_events": int((star + fork + pr_push) * scale * bot_mult),
            "star_events": int(star * scale),
            "fork_events": int(fork * scale),
            "pr_events": int(pr_push * 0.4 * scale),
            "issue_events": int(pr_push * 0.15 * scale),
            "push_events": int(pr_push * 0.6 * scale),
            "release_events": max(1, int(scale)),
            "total_commits": int(pr_push * 1.8 * scale),
        }
        for idx, (name, lang, score, star, fork, pr_push) in enumerate(base_repos, start=1)
    ]

    trend_labels = (
        ["00:00", "04:00", "08:00", "12:00", "16:00", "20:00", "23:45"]
        if period == "daily"
        else ["D-6", "D-5", "D-4", "D-3", "D-2", "D-1", "D-0"]
    )
    trend = [
        {
            "label": lbl,
            "total_events": int(18000 * scale * (i + 1) / 7),
            "total_heat_score": round(42000 * scale * (i + 1) / 7, 1),
        }
        for i, lbl in enumerate(trend_labels)
    ]

    return {
        "meta": {
            "period": period,
            "period_key": period_key,
            "period_label": title,
            "period_subtitle": subtitle,
            "bot_filtered": bot_filtered,
            "updated_at": now_iso,
            "demo_mode": True,
        },
        "overview": {
            "total_events": int(128492 * scale),
            "human_events": int(111017 * scale),
            "bot_events": int(17475 * scale),
            "star_events": int(24189 * scale),
            "fork_events": int(7655 * scale),
            "engagement_events": int(43687 * scale),
            "code_events": int(37262 * scale),
            "collaboration_events": int(30838 * scale),
            "release_events": int(10279 * scale),
            "other_events": int(6426 * scale),
            "total_heat_score": round(294651.5 * scale, 1),
            "active_repo_count": int(8431 * min(scale, 15.0)),
            "avg_ingest_latency_ms": 184.0,
            "heat_delta_pct": 14.8 if period == "daily" else None,
            "active_repo_delta_pct": 6.2 if period == "daily" else None,
        },
        "ranking": ranking,
        "trend": trend,
        "languages": [
            {"rank_no": 1, "language": "Python", "repo_count": 2841, "primary_metric": int(94210 * scale), "metric_label": "★", "secondary_metric": 2841},
            {"rank_no": 2, "language": "TypeScript", "repo_count": 1982, "primary_metric": int(68450 * scale), "metric_label": "★", "secondary_metric": 1982},
            {"rank_no": 3, "language": "Rust", "repo_count": 1124, "primary_metric": int(52180 * scale), "metric_label": "★", "secondary_metric": 1124},
            {"rank_no": 4, "language": "Go", "repo_count": 1065, "primary_metric": int(41900 * scale), "metric_label": "★", "secondary_metric": 1065},
            {"rank_no": 5, "language": "Java", "repo_count": 842, "primary_metric": int(33120 * scale), "metric_label": "★", "secondary_metric": 842},
            {"rank_no": 6, "language": "C++", "repo_count": 577, "primary_metric": int(24840 * scale), "metric_label": "★", "secondary_metric": 577},
        ],
        "rising_repos": [
            {"rank_no": 1, "repo_name": "browser-use/browser-use", "repo_url": "https://github.com/browser-use/browser-use", "language": "Python", "fork_to_star_ratio": 0.14, "stars_per_day": 520},
            {"rank_no": 2, "repo_name": "all-hands-ai/OpenHands", "repo_url": "https://github.com/all-hands-ai/OpenHands", "language": "Python", "fork_to_star_ratio": 0.18, "stars_per_day": 448},
            {"rank_no": 3, "repo_name": "cline/cline", "repo_url": "https://github.com/cline/cline", "language": "TypeScript", "fork_to_star_ratio": 0.12, "stars_per_day": 392},
            {"rank_no": 4, "repo_name": "juspay/hyperswitch", "repo_url": "https://github.com/juspay/hyperswitch", "language": "Rust", "fork_to_star_ratio": 0.11, "stars_per_day": 315},
            {"rank_no": 5, "repo_name": "pathwaycom/pathway", "repo_url": "https://github.com/pathwaycom/pathway", "language": "Python", "fork_to_star_ratio": 0.09, "stars_per_day": 284},
        ],
        "topics": [
            {"rank_no": 1, "topic": "ai-agent", "repo_count": 148, "languages": ["Python", "TypeScript"]},
            {"rank_no": 2, "topic": "llm", "repo_count": 132, "languages": ["Python", "C++", "Go"]},
            {"rank_no": 3, "topic": "mcp", "repo_count": 94, "languages": ["TypeScript", "Python"]},
            {"rank_no": 4, "topic": "rust", "repo_count": 87, "languages": ["Rust"]},
            {"rank_no": 5, "topic": "flink", "repo_count": 63, "languages": ["Java", "Python"]},
            {"rank_no": 6, "topic": "kafka", "repo_count": 58, "languages": ["Java", "Go"]},
            {"rank_no": 7, "topic": "rag", "repo_count": 51, "languages": ["Python"]},
            {"rank_no": 8, "topic": "typescript", "repo_count": 49, "languages": ["TypeScript"]},
        ],
        "pipeline": {
            "current_partition": "dt=2026-12-07 / hr=23 (DEMO)",
            "dedup_hit_rate_pct": 99.8,
            "dirty_record_count": 12,
            "flink": {"status": "HEALTHY", "job_state": "RUNNING", "completed_checkpoints": 42},
            "flink_ui_url": flink_ui_url,
            "hdfs_ui_url": hdfs_ui_url,
        },
    }
