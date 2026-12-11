#!/usr/bin/env bash
set -euo pipefail

# =====================================================================
# Spark 4.3.0 HDFS 数据生命周期每日维护脚本（在虚拟机上运行）
# 功能：
#   1. 清理历史分区孤儿 .inprogress 文件（回收未关闭块空间）
#   2. 补齐并固化前一天 DWS 日汇总层 Parquet
#   3. 将前一天 DWD JSONL 小文件无损合并压缩为 1 个 GZIP 文件
#   4. 按分层 TTL 清理过期分区（DWD 35d / 脏数据 14d / 日ADS 90d / DWS 1095d）
#   5. 清理非运行中历史 Flink Checkpoint 目录
#
# Crontab 定时调度建议（每天凌晨 00:30 自动执行）：
#   30 0 * * * /opt/spark/jobs/run_hdfs_maintenance.sh >> /var/log/github-hdfs-maintenance.log 2>&1
# =====================================================================

ANCHOR_DATE="${1:-$(TZ=Asia/Shanghai date +%F)}"
JAR_PATH="/opt/spark/jobs/github-spark-ranking-1.0.0.jar"

export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"

EXTRA_ARGS=()
if [[ -n "${FLINK_REST_URL:-}" ]]; then
  EXTRA_ARGS+=(--flink-rest-url "${FLINK_REST_URL}")
fi

/opt/spark/bin/spark-submit \
  --class com.github.hotlist.spark.GitHubHdfsMaintenanceJob \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory 1g \
  --executor-memory 1g \
  --conf spark.sql.shuffle.partitions=4 \
  --conf "spark.driver.extraJavaOptions=--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED" \
  "${JAR_PATH}" \
  --anchor-date "${ANCHOR_DATE}" \
  --timezone "${TIMEZONE:-Asia/Shanghai}" \
  --dwd-path "${INPUT_DWD_PATH:-hdfs://namenode:8020/data/github/dwd}" \
  --dws-path "${DWS_PATH:-hdfs://namenode:8020/data/github/dws}" \
  --ads-path "${OUTPUT_ADS_PATH:-hdfs://namenode:8020/data/github/ads}" \
  --checkpoint-dir "${CHECKPOINT_DIR:-hdfs://namenode:8020/flink/checkpoints/github-cleaner}" \
  --dwd-retention-days "${DWD_RETENTION_DAYS:-35}" \
  --dirty-retention-days "${DIRTY_RETENTION_DAYS:-14}" \
  --dws-retention-days "${DWS_RETENTION_DAYS:-1095}" \
  --ads-daily-retention-days "${ADS_DAILY_RETENTION_DAYS:-90}" \
  --checkpoint-retention-days "${CHECKPOINT_RETENTION_DAYS:-0}" \
  --compact-dwd "${COMPACT_DWD:-false}" \
  --build-dws true \
  "${EXTRA_ARGS[@]}"
