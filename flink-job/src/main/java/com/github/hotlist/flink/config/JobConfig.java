package com.github.hotlist.flink.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Runtime job configuration parsed from optional `--config <file>` properties and CLI flags.
 * CLI flags always take precedence over properties file entries.
 */
public class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String mode = "all";
    private String sourceMode = "kafka";
    private String inputFile = "";

    private String kafkaBootstrap = "localhost:9092";
    private String kafkaGroupId = "github-flink-cleaner-group";
    private String kafkaEventsTopic = "github-events";
    private String kafkaReposTopic = "github-hot-repos";
    private String kafkaStartOffset = "latest";
    private String kafkaSecurityProtocol = "PLAINTEXT";
    private String kafkaSaslMechanism = "";
    private String kafkaSaslJaasConfig = "";

    private String outputPath = "./output";
    private String outputFormat = "jsonl";

    private long checkpointIntervalMs = 60000L;
    private String checkpointDir = "";
    private int parallelism = 2;
    private int dedupTtlHours = 24;
    private String partitionTimezone = "UTC";

    private long rollIntervalSec = 300L;
    private long inactivityIntervalSec = 120L;
    private long maxPartSizeMb = 128L;

    private boolean enableRealtimeStats = true;
    private int realtimeUpdateIntervalMin = 5;
    private int realtimeTopN = 50;
    private boolean excludeBotsInRanking = true;
    private boolean dualBotRanking = true;
    private String mysqlUrl = "";
    private String mysqlUser = "root";
    private String mysqlPassword = "";

    public static JobConfig fromArgs(String[] args) throws IOException {
        Map<String, String> cliMap = parseCliArgs(args);
        Map<String, String> merged = new HashMap<>();

        String configPath = cliMap.get("config");
        if (configPath != null && !configPath.isBlank()) {
            Properties props = new Properties();
            try (InputStream in = Files.newInputStream(Path.of(configPath.trim()))) {
                props.load(in);
            }
            for (String name : props.stringPropertyNames()) {
                merged.put(name.trim(), props.getProperty(name).trim());
            }
        }
        merged.putAll(cliMap);

        JobConfig cfg = new JobConfig();
        cfg.mode = getStr(merged, "mode", cfg.mode).toLowerCase();
        cfg.sourceMode = getStr(merged, "source-mode", cfg.sourceMode).toLowerCase();
        cfg.inputFile = getStr(merged, "input-file", cfg.inputFile);

        cfg.kafkaBootstrap = getStr(merged, "kafka-bootstrap", cfg.kafkaBootstrap);
        cfg.kafkaGroupId = getStr(merged, "kafka-group-id", cfg.kafkaGroupId);
        cfg.kafkaEventsTopic = getStr(merged, "kafka-events-topic", cfg.kafkaEventsTopic);
        cfg.kafkaReposTopic = getStr(merged, "kafka-repos-topic", cfg.kafkaReposTopic);
        cfg.kafkaStartOffset = getStr(merged, "kafka-start-offset", cfg.kafkaStartOffset).toLowerCase();
        cfg.kafkaSecurityProtocol = getStr(merged, "kafka-security-protocol", cfg.kafkaSecurityProtocol).toUpperCase();
        cfg.kafkaSaslMechanism = getStr(merged, "kafka-sasl-mechanism", cfg.kafkaSaslMechanism);
        cfg.kafkaSaslJaasConfig = getStr(merged, "kafka-sasl-jaas-config", cfg.kafkaSaslJaasConfig);

        cfg.outputPath = trimTrailingSlash(getStr(merged, "output-path", cfg.outputPath));
        cfg.outputFormat = getStr(merged, "output-format", cfg.outputFormat).toLowerCase();

        cfg.checkpointIntervalMs = getLong(merged, "checkpoint-interval-ms", cfg.checkpointIntervalMs);
        cfg.checkpointDir = trimTrailingSlash(getStr(merged, "checkpoint-dir", cfg.checkpointDir));
        cfg.parallelism = getInt(merged, "parallelism", cfg.parallelism);
        cfg.dedupTtlHours = getInt(merged, "dedup-ttl-hours", cfg.dedupTtlHours);
        cfg.partitionTimezone = getStr(merged, "partition-timezone", cfg.partitionTimezone);

        cfg.rollIntervalSec = getLong(merged, "roll-interval-sec", cfg.rollIntervalSec);
        cfg.inactivityIntervalSec = getLong(merged, "inactivity-interval-sec", cfg.inactivityIntervalSec);
        cfg.maxPartSizeMb = getLong(merged, "max-part-size-mb", cfg.maxPartSizeMb);

        cfg.enableRealtimeStats = getBool(merged, "enable-realtime-stats", cfg.enableRealtimeStats);
        cfg.realtimeUpdateIntervalMin = getInt(merged, "realtime-update-interval-min", cfg.realtimeUpdateIntervalMin);
        cfg.realtimeTopN = getInt(merged, "realtime-top-n", cfg.realtimeTopN);
        cfg.excludeBotsInRanking = getBool(merged, "exclude-bots-in-ranking", cfg.excludeBotsInRanking);
        cfg.dualBotRanking = getBool(merged, "dual-bot-ranking", cfg.dualBotRanking);
        cfg.mysqlUrl = getStr(merged, "mysql-url", cfg.mysqlUrl);
        cfg.mysqlUser = getStr(merged, "mysql-user", cfg.mysqlUser);
        String envPassword = System.getenv("MYSQL_PASSWORD");
        cfg.mysqlPassword = getStr(merged, "mysql-password",
                envPassword == null ? cfg.mysqlPassword : envPassword);

        cfg.validate();
        return cfg;
    }

    private static Map<String, String> parseCliArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        if (args == null) {
            return map;
        }
        for (int i = 0; i < args.length; i++) {
            String token = args[i];
            if (!token.startsWith("--")) {
                continue;
            }
            String key = token.substring(2);
            int eqIdx = key.indexOf('=');
            if (eqIdx > 0) {
                map.put(key.substring(0, eqIdx).trim(), key.substring(eqIdx + 1).trim());
            } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                map.put(key.trim(), args[++i].trim());
            } else {
                map.put(key.trim(), "true");
            }
        }
        return map;
    }

    private void validate() {
        if (!"all".equals(mode) && !"events".equals(mode) && !"repos".equals(mode)) {
            throw new IllegalArgumentException("Invalid --mode: " + mode + " (expected all|events|repos)");
        }
        if (!"kafka".equals(sourceMode) && !"file".equals(sourceMode)) {
            throw new IllegalArgumentException("Invalid --source-mode: " + sourceMode + " (expected kafka|file)");
        }
        if ("file".equals(sourceMode) && (inputFile == null || inputFile.isBlank())) {
            throw new IllegalArgumentException("--input-file is required when --source-mode=file");
        }
        if (!"jsonl".equals(outputFormat) && !"tsv".equals(outputFormat)) {
            throw new IllegalArgumentException("Invalid --output-format: " + outputFormat + " (expected jsonl|tsv)");
        }
        if (!"latest".equals(kafkaStartOffset) && !"earliest".equals(kafkaStartOffset) && !"committed".equals(kafkaStartOffset)) {
            throw new IllegalArgumentException("Invalid --kafka-start-offset: " + kafkaStartOffset);
        }
        if (parallelism < 1) {
            throw new IllegalArgumentException("--parallelism must be >= 1");
        }
        if (dedupTtlHours < 1) {
            throw new IllegalArgumentException("--dedup-ttl-hours must be >= 1");
        }
        if (realtimeUpdateIntervalMin < 1) {
            throw new IllegalArgumentException("--realtime-update-interval-min must be >= 1");
        }
        if (realtimeTopN < 1) {
            throw new IllegalArgumentException("--realtime-top-n must be >= 1");
        }
    }

    private static String getStr(Map<String, String> map, String key, String def) {
        String val = map.get(key);
        return (val == null || val.isBlank()) ? def : val.trim();
    }

    private static int getInt(Map<String, String> map, String key, int def) {
        String val = map.get(key);
        return (val == null || val.isBlank()) ? def : Integer.parseInt(val.trim());
    }

    private static long getLong(Map<String, String> map, String key, long def) {
        String val = map.get(key);
        return (val == null || val.isBlank()) ? def : Long.parseLong(val.trim());
    }

    private static boolean getBool(Map<String, String> map, String key, boolean def) {
        String val = map.get(key);
        return (val == null || val.isBlank()) ? def : Boolean.parseBoolean(val.trim());
    }

    private static String trimTrailingSlash(String path) {
        if (path == null || path.isEmpty() || "/".equals(path)) {
            return path;
        }
        String result = path;
        while (result.length() > 1 && result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    public String getMode() { return mode; }
    public String getSourceMode() { return sourceMode; }
    public String getInputFile() { return inputFile; }
    public String getKafkaBootstrap() { return kafkaBootstrap; }
    public String getKafkaGroupId() { return kafkaGroupId; }
    public String getKafkaEventsTopic() { return kafkaEventsTopic; }
    public String getKafkaReposTopic() { return kafkaReposTopic; }
    public String getKafkaStartOffset() { return kafkaStartOffset; }
    public String getKafkaSecurityProtocol() { return kafkaSecurityProtocol; }
    public String getKafkaSaslMechanism() { return kafkaSaslMechanism; }
    public String getKafkaSaslJaasConfig() { return kafkaSaslJaasConfig; }
    public String getOutputPath() { return outputPath; }
    public String getOutputFormat() { return outputFormat; }
    public long getCheckpointIntervalMs() { return checkpointIntervalMs; }
    public String getCheckpointDir() { return checkpointDir; }
    public int getParallelism() { return parallelism; }
    public int getDedupTtlHours() { return dedupTtlHours; }
    public String getPartitionTimezone() { return partitionTimezone; }
    public long getRollIntervalSec() { return rollIntervalSec; }
    public long getInactivityIntervalSec() { return inactivityIntervalSec; }
    public long getMaxPartSizeMb() { return maxPartSizeMb; }
    public boolean isEnableRealtimeStats() { return enableRealtimeStats; }
    public int getRealtimeUpdateIntervalMin() { return realtimeUpdateIntervalMin; }
    public int getRealtimeTopN() { return realtimeTopN; }
    public boolean isExcludeBotsInRanking() { return excludeBotsInRanking; }
    public boolean isDualBotRanking() { return dualBotRanking; }
    public String getMysqlUrl() { return mysqlUrl; }
    public String getMysqlUser() { return mysqlUser; }
    public String getMysqlPassword() { return mysqlPassword; }
}
