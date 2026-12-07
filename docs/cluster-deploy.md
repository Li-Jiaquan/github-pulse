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
3. **Spark 4.3.0**：本地打包 `github-spark-ranking-1.0.0.jar`，配合 `spark-job/scripts/run_spark_rankings.sh` 加入 `crontab` 每小时执行一次即可持续刷新周/月/年榜。
4. **本地大屏**：在 `dashboard/.env` 中填写 `MYSQL_HOST=<MASTER_IP>`、`FLINK_REST_URL=http://<MASTER_IP>:8081` 后执行 `uv run github-dashboard`。
