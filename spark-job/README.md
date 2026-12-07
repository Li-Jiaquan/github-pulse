# GitHub 热榜 Spark 周/月/年离线统计作业 (`github-spark-ranking`)

面向实时 GitHub 热榜可视化大屏大数据链路的第三步：**HDFS 3.5.0（Flink 清洗后的 DWD 明细）→ Apache Spark 4.3.0 批量统计 → HDFS ADS（Parquet）& MySQL 8.4.13（大屏周/月/年榜直查）**。

---

## 1. 在整个大数据链路中的位置

```text
collector (Python) ──► Kafka 4.3.2
                                 │
                                 ▼
                         flink-job (Flink 2.3.1)
                           ├── 实时天排行榜 (00:00 重置，每 5 分钟刷新) ──► MySQL / HDFS ADS
                           └── 清洗去重明细 (dwd_github_events / dwd_github_hot_repos) ──► HDFS DWD
                                                                                              │
                                                                                              ▼
                                                                                      spark-job (Spark 4.3.0)
                                                                                        ├── 周榜 / 月榜 / 年榜 Top N
                                                                                        ├── 周 / 月 / 年编程语言热度占比
                                                                                        └── 周 / 月 / 年每日活跃趋势曲线
                                                                                              │
                                                                                              ▼
                                                                                    HDFS ADS (Parquet) + MySQL 8.4
                                                                                              │
                                                                                              ▼
                                                                                         dashboard 大屏
```

---

## 2. 核心统计指标

1. **周 / 月 / 年热榜排行榜 (`ads_github_period_ranking`)**：
   - 支持 ISO 自然周（`YYYY-Www`，周一至周日）或近 7 天滚动窗口（`--week-mode rolling7`）、自然月（`YYYY-MM`）、自然年（`YYYY`）。
   - 跨周期按 `event_id` 全局去重，默认过滤 Bot 机器人事件，并自动关联 `dwd_github_hot_repos` 补全 `language`、`description`、`topics_csv`、`license_spdx`、`latest_stars`、`latest_forks`。
   - 统计 `total_heat_score`、`total_events`、`star_events`、`fork_events`、`pr_events`、`issue_events`、`push_events`、`release_events`、`total_commits`、`unique_actors`（参与开发者去重数）和 `active_days`（周期内活跃天数）。
2. **周 / 月 / 年编程语言热度分布 (`ads_github_period_language_stats`)**：
   - 统计各编程语言的活跃仓库数、事件数、热度总分及 `heat_share_pct`（热度占比 %）。
3. **周 / 月 / 年每日趋势曲线 (`ads_github_period_daily_trend`)**：
   - 按天输出 `total_events`、`human_events`、`bot_events`、`active_repo_count`、`unique_actor_count` 与 `total_heat_score`，方便大屏渲染折线图。

---

## 3. 编译与打包（本地 Windows）

```powershell
cd spark-job

# 运行单元测试（含本地 Spark 4.3.0 端到端测试）
mvn test

# 编译打包为可提交至 Spark 4.3.0 集群的 Fat JAR
mvn clean package -DskipTests
```

打包产物位于：`spark-job/target/github-spark-ranking-1.0.0.jar`。

---

## 4. 部署至虚拟机 Spark 4.3.0 运行

### 4.1 MySQL 8.4 建表
在虚拟机 MySQL 中执行 [mysql_period_ddl.sql](sql/mysql_period_ddl.sql) 创建周/月/年榜三张结果表。

### 4.2 上传 JAR 与调度脚本
```powershell
scp spark-job/target/github-spark-ranking-1.0.0.jar root@<CLUSTER_IP>:/opt/spark/jobs/
scp spark-job/scripts/run_spark_rankings.sh root@<CLUSTER_IP>:/opt/spark/jobs/
```

### 4.3 使用 `spark-submit` 运行
```bash
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop

/opt/spark/bin/spark-submit \
  --class com.github.hotlist.spark.GitHubPeriodRankingJob \
  --master local[*] \
  /opt/spark/jobs/github-spark-ranking-1.0.0.jar \
  --period all \
  --week-mode iso \
  --timezone Asia/Shanghai \
  --input-dwd-path hdfs://<CLUSTER_IP>:8020/data/github/dwd \
  --output-ads-path hdfs://<CLUSTER_IP>:8020/data/github/ads \
  --output-format parquet \
  --top-n 50 \
  --year-top-n 100 \
  --mysql-url "jdbc:mysql://<CLUSTER_IP>:3306/github_hotlist?useUnicode=true&characterEncoding=utf8&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai" \
  --mysql-user root \
  --mysql-password "你的MySQL密码"
```

> 可在虚拟机 `crontab -e` 中配置每小时跑一次 [run_spark_rankings.sh](scripts/run_spark_rankings.sh)（默认启用 `--use-dws true` 增量维护 DWS 日汇总层并刷新周/月/年榜），并配置每天凌晨 `00:30` 跑一次 [run_hdfs_maintenance.sh](scripts/run_hdfs_maintenance.sh) 完成 DWD 小文件无损 GZIP 合并、孤儿 `.inprogress` 回收与分层 TTL 清理（DWD 35d / 脏数据 14d / 日 ADS 90d / DWS 1095d / 废弃 Checkpoint 3d）。
