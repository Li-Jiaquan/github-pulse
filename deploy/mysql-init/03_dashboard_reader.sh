#!/usr/bin/env bash
# Also safe to rerun with docker compose exec when upgrading an existing volume.
(
  set -euo pipefail
  db="${MYSQL_DATABASE:?}"
  user="${DASHBOARD_MYSQL_USER:?}"
  pass="${DASHBOARD_MYSQL_PASSWORD:?}"
  if [[ "$user" == root || "$user" == "${MYSQL_USER:-}" ]]; then
    echo "The dashboard must have its own MySQL user." >&2
    exit 1
  fi
  db="${db//\`/\`\`}"
  user="${user//\'/\'\'}"
  pass="${pass//\'/\'\'}"
  tables=(
    ads_flink_pipeline_metrics
    ads_github_daily_ranking ads_github_daily_overview ads_github_daily_trend_5m
    ads_github_daily_language_stats ads_github_rising_repos ads_github_daily_topic_stats
    ads_github_period_ranking ads_github_period_language_stats ads_github_period_overview
    ads_github_period_rising_repos ads_github_period_topic_stats ads_github_period_daily_trend
  )
  {
    cat <<SQL
SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES';
CREATE USER IF NOT EXISTS '$user'@'%' IDENTIFIED BY '$pass' REQUIRE SSL;
ALTER USER '$user'@'%' IDENTIFIED BY '$pass' REQUIRE SSL;
REVOKE ALL PRIVILEGES, GRANT OPTION FROM '$user'@'%';
SQL
    for table in "${tables[@]}"; do
      printf "GRANT SELECT ON \`%s\`.\`%s\` TO '%s'@'%%';\n" "$db" "$table" "$user"
    done
  } | MYSQL_PWD="${MYSQL_ROOT_PASSWORD:?}" mysql --protocol=socket --user=root --batch --binary-mode
)
