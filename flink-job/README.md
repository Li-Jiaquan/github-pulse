# GitHub 热榜 Flink 实时清洗与 HDFS 入湖作业 (`github-flink-cleaner`)

面向实时 GitHub 热榜可视化大屏大数据链路的第二步：**Kafka 4.3.2 → Apache Flink 2.3.1 实时清洗去重 → HDFS 3.5.0（Hive 分区目录）→ Hive 4.2.1 / Spark 4.3.0 统计分析**。

本工程代码位于 `flink-job`，在本地使用 Maven 编译打包（Java 17 字节码），上传至集群（`Flink 2.3.1` + `OpenJDK 17/21`）运行。

---

## 1. 整体架构与数据流

```text
collector (Python)
  ├── Topic: github-events       ──► EventCleaning ──► KeyedDedup (24h TTL)
  │                                       │                ├── 分支 A：HDFS DWD 明细 (dwd_github_events，供周/月/年榜统计)
  │                                       │                └── 分支 B：实时天排行榜 & 概览 (每日 0:00 重置、每 5 分钟刷新)
  │                                       │                           ├──► HDFS ADS (ads_github_daily_ranking / overview)
  │                                       │                           └──► MySQL 8.4 (可选直写大屏表)
  │                                       ▼ (Dirty SideOutput)
  │                                dwd_github_dirty_records ──► HDFS
  │                                       ▲ (Dirty SideOutput)
  └── Topic: github-hot-repos    ──► RepoCleaning  ──► KeyedDedup (24h TTL) ──► HDFS DWD (dwd_github_hot_repos)
```

### 核心清洗与增强能力

1. **格式规范化与空值治理**：
   - 将仓库 `repo_name` 拆分为 `repo_owner` 与 `repo_short_name`，校验 `owner/repo` 合法性。
   - 多行仓库简介 `description` 清洗为单行（去除 `\r`/`\n`/`\t`、压缩空白、截断 500 字符），避免下游 Hive/Spark 解析错行。
   - `language` 空值统一为 `"Unknown"`，`license_spdx` 空值或 `NOASSERTION` 统一为 `"None"`，标签 `topics` 统一转小写去重后输出 `topics_csv`。
2. **业务字段派生**：
   - **事件流**：自动划分 `event_category`（`ENGAGEMENT` / `CODE` / `COLLABORATION` / `RELEASE` / `OTHER`）、识别机器人账号 `is_bot`（如 `*[bot]`、`dependabot`、`renovate`）、提取 `branch_or_tag`、计算采集延迟 `ingest_latency_ms`。
   - **热门榜单**：自动计算 `fork_to_star_ratio`、`issue_to_star_ratio`、仓库存活天数 `repo_age_days` 与日均涨星速度 `stars_per_day`。
3. **状态去重与脏数据隔离**：
   - 基于 Flink `ValueState` + `StateTtlConfig`（默认 24 小时 TTL），分别按 `event_id` 和 `snapshot_id:repo_id` 精确去重。
   - 任何 JSON 语法错误、关键字段缺失、负数指标、非法时间格式的记录自动分流至 `dwd_github_dirty_records` 侧输出流，不中断主流程。
4. **Hive 标准分区落盘**：
   - 使用 `FileSink` 按 `dt=yyyy-MM-dd/hr=HH` 自动分桶写入 HDFS，支持 `jsonl`（推荐，直接对接 Hive 4 `STORED AS JSONFILE`）和 `tsv` 两种格式。
5. **一边清洗一边实时统计（每日 0:00 重置、每 5 分钟更新天榜）**：
   - 按 `--partition-timezone`（如 `Asia/Shanghai`）计算 `dt` 作为状态 Key：每天 `00:00` 自动切分新一天状态并重置排行榜，每 5 分钟（`--realtime-update-interval-min 5`）输出最新天排行榜 Top N 与全站概览到 HDFS ADS 目录，并支持通过 `--mysql-url` 直写虚拟机 MySQL 8.4 驱动大屏。

---

## 2. 编译与打包（本地 Windows）

```powershell
cd flink-job

# 运行全部单元测试
mvn test

# 编译并打包为可提交至 Flink 集群的 Fat JAR
mvn clean package -DskipTests
```

打包产物位于：`flink-job/target/github-flink-cleaner-1.0.0.jar`。

---

## 3. 提交至虚拟机 Flink 2.3.1 集群运行

### 3.1 上传 JAR 与配置文件

```powershell
scp flink-job/target/github-flink-cleaner-1.0.0.jar root@<CLUSTER_IP>:/opt/flink/jobs/
scp flink-job/config/application.properties.example root@<CLUSTER_IP>:/opt/flink/jobs/application.properties
```

### 3.2 在虚拟机上提交作业（对接 Kafka 4.3.2 与 HDFS 3.5.0）

确保 Flink 所在节点已设置 `HADOOP_CLASSPATH` 以便识别 `hdfs://` 协议：

```bash
export HADOOP_CLASSPATH=$(/opt/hadoop/bin/hadoop classpath)

/opt/flink/bin/flink run -d \
  -c com.github.hotlist.flink.GitHubFlinkCleaningJob \
  /opt/flink/jobs/github-flink-cleaner-1.0.0.jar \
  --mode all \
  --source-mode kafka \
  --kafka-bootstrap <CLUSTER_IP>:9092 \
  --kafka-start-offset latest \
  --output-path hdfs://<CLUSTER_IP>:8020/data/github/dwd \
  --output-format jsonl \
  --checkpoint-interval-ms 60000 \
  --checkpoint-dir hdfs://<CLUSTER_IP>:8020/flink/checkpoints/github-cleaner \
  --parallelism 2 \
  --partition-timezone Asia/Shanghai \
  --enable-realtime-stats true \
  --realtime-update-interval-min 5 \
  --realtime-top-n 50 \
  --mysql-url "jdbc:mysql://<CLUSTER_IP>:3306/github_hotlist?useUnicode=true&characterEncoding=utf8&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai" \
  --mysql-user root \
  --mysql-password "你的MySQL密码"
```

---

## 4. 本地离线调试（配合 `collector` 的 JSONL 文件）

无需启动 Kafka 或 HDFS，可直接读取 `collector` 生成的 `--dump-file` JSONL 文件验证清洗效果：

1. 在 `collector` 中先采集一份样本：
   ```powershell
   cd collector
   uv run github-collector --dry-run --once --mode all --dump-file ..\flink-job\sample_input.jsonl
   ```
2. 使用 `standalone` profile 打包并运行本地文件模式（若本地使用 JDK 17+，需附带 `--add-opens` 参数）：
   ```powershell
   cd flink-job
   mvn clean package -Pstandalone -DskipTests
   java --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED `
        -jar target\github-flink-cleaner-1.0.0.jar `
        --mode all --source-mode file --input-file .\sample_input.jsonl --output-path .\output --parallelism 1
   ```
   输出将按 `output/dwd_github_events/dt=.../hr=.../` 和 `output/dwd_github_hot_repos/dt=.../hr=.../` 自动生成。

---

## 5. MySQL 8.4 实时大屏与 Hive 4.2.1 周/月/年榜统计

- **实时天排行榜（MySQL）**：先在虚拟机 MySQL 8.4 中执行 [mysql_ddl.sql](sql/mysql_ddl.sql) 建库建表，Flink 每 5 分钟自动更新今日榜单，每天 `00:00` 自动切分新 `stat_date`。
- **离线周 / 月 / 年排行榜（Hive + HDFS）**：清洗后的全量明细持续落盘在 HDFS `/data/github/dwd/`，在 Hive 4.2.1 中执行 [hive_ddl.sql](sql/hive_ddl.sql) 即可直接统计周榜、月榜、年榜、编程语言热度、Bot 占比与热门 Topic。
