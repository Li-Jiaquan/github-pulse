#!/usr/bin/env bash
set -euo pipefail

INTERVAL="${SPARK_REFRESH_INTERVAL_SEC:-1800}"
echo "Waiting 90s for initial Flink DWD files..."
sleep 90

LAST_MAINT_DATE=""

while true; do
  TODAY="$(TZ="${TIMEZONE:-Asia/Shanghai}" date +%F)"
  echo "[$(date -Iseconds)] Running Spark period ranking (DWS -> WEEK / MONTH / YEAR)..."
  /opt/spark/bin/spark-submit \
    --class com.github.hotlist.spark.GitHubPeriodRankingJob \
    --master "local[2]" \
    --driver-memory 1g \
    --conf spark.sql.shuffle.partitions=4 \
    --conf "spark.driver.extraJavaOptions=--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED" \
    /opt/spark/jobs/github-spark-ranking-1.0.0.jar \
    --period all \
    --week-mode iso \
    --timezone "${TIMEZONE:-Asia/Shanghai}" \
    --input-dwd-path file:///data/github/dwd \
    --dws-path file:///data/github/dws \
    --use-dws true \
    --output-ads-path file:///data/github/ads \
    --output-format parquet \
    --top-n 50 \
    --year-top-n 100 \
    --dual-bot-mode true \
    --mysql-url "jdbc:mysql://mysql:3306/${MYSQL_DATABASE:-github_hotlist}?useUnicode=true&characterEncoding=utf8&sslMode=REQUIRED&serverTimezone=${TIMEZONE:-Asia/Shanghai}" \
    --mysql-user "${MYSQL_USER:-hotlist}" || echo "Spark batch exited with error, will retry next cycle."

  if [[ "${LAST_MAINT_DATE}" != "${TODAY}" ]]; then
    echo "[$(date -Iseconds)] Running daily HDFS/data lifecycle maintenance (compaction + TTL)..."
    if /opt/spark/bin/spark-submit \
      --class com.github.hotlist.spark.GitHubHdfsMaintenanceJob \
      --master "local[2]" \
      --driver-memory 1g \
      --conf spark.sql.shuffle.partitions=4 \
      --conf "spark.driver.extraJavaOptions=--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED" \
      /opt/spark/jobs/github-spark-ranking-1.0.0.jar \
      --anchor-date "${TODAY}" \
      --timezone "${TIMEZONE:-Asia/Shanghai}" \
      --dwd-path file:///data/github/dwd \
      --dws-path file:///data/github/dws \
      --ads-path file:///data/github/ads \
      --compact-dwd false; then
      LAST_MAINT_DATE="$TODAY"
    else
      echo "Maintenance exited with error, will retry next cycle."
    fi
  fi

  echo "Sleeping ${INTERVAL}s until next Spark refresh..."
  sleep "${INTERVAL}"
done
