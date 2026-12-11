# 多节点分布式集群部署指南

本文档介绍如何在 **4 台 Linux 节点**（1 台 Master + 3 台 Worker）上部署完整的 **HDFS 3.5.0 + Kafka 4.3.2 KRaft + Flink 2.3.1 + Spark 4.3.0 + MySQL 8.4** 集群。

## 1. 节点规划

| 主机名 | 建议配置 | 部署组件 |
| --- | --- | --- |
| `node-master` (`<MASTER_IP>`) | 4C 6G | HDFS NameNode、MySQL 8.4、`collector`、Flink 2.3.1、Spark 4.3.0 |
| `node-worker-1` (`<WORKER1_IP>`) | 2C 2G+ | HDFS DataNode、Kafka KRaft (`node.id=1`) |
| `node-worker-2` (`<WORKER2_IP>`) | 2C 2G+ | HDFS DataNode、Kafka KRaft (`node.id=2`) |
| `node-worker-3` (`<WORKER3_IP>`) | 2C 2G+ | HDFS DataNode、Kafka KRaft (`node.id=3`) |

## 2. 基础环境准备（全部节点）

1. 配置 `/etc/hosts` 写入 4 个节点真实内网 IP，并配置从 `node-master` 到 3 个 Worker 的免密 SSH。
2. 在 `/etc/profile.d/bigdata.sh` 配置统一环境变量（推荐 OpenJDK 17）：
   ```bash
   export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
   export HADOOP_HOME=/opt/hadoop
   export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
   export HADOOP_CLASSPATH=$($HADOOP_HOME/bin/hadoop classpath)
   ```

## 3. 启动 HDFS 3.5.0 & Kafka 4.3.2 KRaft

1. **HDFS**：在 `core-site.xml` 设置 `fs.defaultFS=hdfs://node-master:8020`，在 `node-master` 格式化并启动 NameNode，在 3 台 Worker 启动 DataNode，创建 `/data/github/dwd`、`/data/github/ads`、`/flink/checkpoints/github-cleaner`。
2. **Kafka**：使用 `kafka-storage.sh random-uuid` 生成集群 UUID，在 3 台 Worker 配置 `process.roles=broker,controller` 并格式化启动，创建 3 分区 2 副本的 `github-events` 与 `github-hot-repos`。

## 4. 初始化 MySQL 8.4

在 `node-master` 的 MySQL 8.4 中开启远程连接（`bind-address = 0.0.0.0`），创建业务账号并依次导入：
- `flink-job/sql/mysql_ddl.sql`
- `spark-job/sql/mysql_period_ddl.sql`

## 5. 启动采集、Flink 与 Spark

1. **采集脚本**：在 `node-master` 运行 `uv sync && uv run github-collector`。
2. **Flink 2.3.1**：在 `/opt/flink/conf/config.yaml` 中为 Java 17 补齐 `--add-opens` 参数，本地 `mvn clean package -DskipTests` 后提交 `github-flink-cleaner-1.0.0.jar`。
   Flink 管理端仅对私网或认证代理开放。多节点部署应配置 ZooKeeper HA，并将 HA 元数据和 checkpoint 放在各 JobManager 可访问的 HDFS 上。升级前保留并校验 savepoint。
3. **Spark 4.3.0**：本地打包 `github-spark-ranking-1.0.0.jar`，配合 `spark-job/scripts/run_spark_rankings.sh`（基于 DWS 日汇总层计算周/月/年榜）和 `spark-job/scripts/run_hdfs_maintenance.sh`（分层 TTL 清理和可选的离线合并）加入 `crontab`：
   ```cron
   5 * * * * . /opt/spark/jobs/spark.env && /opt/spark/jobs/run_spark_rankings.sh all >> /var/log/github-spark-ranking.log 2>&1
   30 0 * * * . /opt/spark/jobs/spark.env && /opt/spark/jobs/run_hdfs_maintenance.sh >> /var/log/github-hdfs-maintenance.log 2>&1
   ```
4. **HDFS 数据生命周期与分层治理**：
   - **DWD 明细层**（`/data/github/dwd`）：Flink 生产环境推荐 `--roll-interval-sec 900 --inactivity-interval-sec 300 --checkpoint-interval-ms 120000`；默认保留明细 **35 天**、脏数据 **14 天**。小文件合并默认关闭。仅在 Flink 写入已暂停、受影响日期的文件已完成提交时通过 `COMPACT_DWD=true` 手动合并。发生中断时，下一次维护或排名作业会先找回缺失的原分区。若原分区和 `.bak` 同时存在，保留两份并核对后再继续。
   - **DWS 日汇总层**（`/data/github/dws`）：按 `dt` 分区的 Parquet 日聚合表（含轻量 `(dt, bot_filtered, repo_name, actor_login)` 去重索引），默认保留 **1095 天（3 年）**，支撑周/月/年榜高速精确重算。
   - **ADS 与 Checkpoints**：Flink 取消作业时保留外部 checkpoint。checkpoint 和 `.inprogress` 的自动删除默认关闭，启用前先验证恢复点和文件归属。Kafka 建议配置 `log.retention.hours=72`。Spark 排名和维护共享仓库锁。HDFS 下若异常终止遗留 `_spark_warehouse.lock`，先确认没有活跃 Spark 任务，再移除锁并重试。
5. **本地大屏**：在 `dashboard/.env` 中填写 `MYSQL_HOST=<MASTER_IP>`、`FLINK_REST_URL=http://<MASTER_IP>:8081` 后执行 `uv run github-dashboard`。
