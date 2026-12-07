#!/usr/bin/env bash
set -euo pipefail

echo "Waiting for Flink JobManager REST API..."
until curl -sf http://flink-jobmanager:8081/overview >/dev/null 2>&1; do
  sleep 3
done

echo "Waiting for Kafka broker..."
sleep 8

echo "Submitting GitHubFlinkCleaningJob..."
export JVM_ARGS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED"

/opt/flink/bin/flink run -d \
  -m flink-jobmanager:8081 \
  -c com.github.hotlist.flink.GitHubFlinkCleaningJob \
  /opt/flink/jobs/github-flink-cleaner-1.0.0.jar \
  --mode all \
  --source-mode kafka \
  --kafka-bootstrap kafka:9092 \
  --kafka-start-offset earliest \
  --output-path file:///data/github/dwd \
  --output-format jsonl \
  --checkpoint-interval-ms 60000 \
  --checkpoint-dir file:///data/github/checkpoints/github-cleaner \
  --roll-interval-sec 120 \
  --inactivity-interval-sec 60 \
  --parallelism 2 \
  --partition-timezone "${TIMEZONE:-Asia/Shanghai}" \
  --enable-realtime-stats true \
  --realtime-update-interval-min 5 \
  --realtime-top-n 50 \
  --dual-bot-ranking true \
  --mysql-url "jdbc:mysql://mysql:3306/${MYSQL_DATABASE:-github_hotlist}?useUnicode=true&characterEncoding=utf8&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=${TIMEZONE:-Asia/Shanghai}" \
  --mysql-user "${MYSQL_USER:-hotlist}" \
  --mysql-password "${MYSQL_PASSWORD:-hotlist_change_me}"

echo "Flink job submitted successfully."
