#!/usr/bin/env bash
set -euo pipefail

# =====================================================================
# Spark 4.3.0 周/月/年热榜统计提交脚本（在虚拟机上运行）
# 用法示例：
#   ./run_spark_rankings.sh all
#   ./run_spark_rankings.sh week 2026-12-07
#   ./run_spark_rankings.sh month 2026-12-07
#   ./run_spark_rankings.sh year 2026-12-07
#
# Crontab 定时调度建议（每小时刷新一次周/月/年榜）：
#   0 * * * * /opt/spark/jobs/run_spark_rankings.sh all >> /var/log/github-spark-ranking.log 2>&1
# =====================================================================

PERIOD="${1:-all}"
ANCHOR_DATE="${2:-$(TZ=Asia/Shanghai date +%F)}"
JAR_PATH="/opt/spark/jobs/github-spark-ranking-1.0.0.jar"

export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"

EXTRA_MYSQL_ARGS=()
if [[ -n "${MYSQL_URL:-}" ]]; then
  EXTRA_MYSQL_ARGS+=(--mysql-url "${MYSQL_URL}" --mysql-user "${MYSQL_USER:-root}" --mysql-password "${MYSQL_PASSWORD:-}")
fi

/opt/spark/bin/spark-submit \
  --class com.github.hotlist.spark.GitHubPeriodRankingJob \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory 1g \
  --executor-memory 1g \
  --conf spark.sql.shuffle.partitions=4 \
  --conf "spark.driver.extraJavaOptions=--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED" \
  "${JAR_PATH}" \
  --period "${PERIOD}" \
  --anchor-date "${ANCHOR_DATE}" \
  --week-mode iso \
  --timezone Asia/Shanghai \
  --input-dwd-path "${INPUT_DWD_PATH:-hdfs://namenode:8020/data/github/dwd}" \
  --dws-path "${DWS_PATH:-hdfs://namenode:8020/data/github/dws}" \
  --use-dws true \
  --output-ads-path "${OUTPUT_ADS_PATH:-hdfs://namenode:8020/data/github/ads}" \
  --output-format parquet \
  --top-n 50 \
  --year-top-n 100 \
  --exclude-bots true \
  --dual-bot-mode true \
  "${EXTRA_MYSQL_ARGS[@]}"
