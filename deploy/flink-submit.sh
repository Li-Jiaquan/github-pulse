#!/usr/bin/env bash
set -euo pipefail

rest_url=http://flink-jobmanager:8081
job_name=GitHub-HotList-Flink-Cleaning-Job
marker=/data/github/.flink-submitted
jobs=""
for ((attempt = 0; attempt < 40; attempt++)); do
  jobs="$(curl --fail --silent --max-time 4 "$rest_url/jobs/overview" || true)"
  if jq -e '.jobs | type == "array"' >/dev/null 2>&1 <<< "$jobs"; then
    if jq -e --arg name "$job_name" '
      any(.jobs[]; .name == $name and (.state as $state |
        ["FINISHED", "CANCELED", "FAILED"] | index($state) | not))' >/dev/null <<< "$jobs"; then
      touch "$marker"
      echo "Flink job already present; ZooKeeper HA manages recovery."
      exit 0
    fi
    if [[ ! -e "$marker" ]]; then
      break
    fi
  fi
  sleep 3
done
jq -e '.jobs | type == "array"' >/dev/null <<< "$jobs"

restore=()
if [[ -n "${FLINK_RESTORE_PATH:-}" ]]; then
  restore=(-s "$FLINK_RESTORE_PATH")
elif [[ -e "$marker" ]] ||
     [[ -d /data/github/checkpoints && -n "$(find /data/github/checkpoints -name _metadata -print -quit)" ]] ||
     [[ -d /data/github/dwd && -n "$(find /data/github/dwd -type f -print -quit)" ]]; then
  echo "Flink state or DWD data exists. Restore from a verified checkpoint/savepoint with FLINK_RESTORE_PATH." >&2
  exit 1
fi

echo "Submitting GitHubFlinkCleaningJob..."
export JVM_ARGS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED"

/opt/flink/bin/flink run -d "${restore[@]}" \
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
  --mysql-url "jdbc:mysql://mysql:3306/${MYSQL_DATABASE:-github_hotlist}?useUnicode=true&characterEncoding=utf8&sslMode=REQUIRED&serverTimezone=${TIMEZONE:-Asia/Shanghai}" \
  --mysql-user "${MYSQL_USER:-hotlist}"

touch "$marker"
echo "Flink job submitted successfully."
