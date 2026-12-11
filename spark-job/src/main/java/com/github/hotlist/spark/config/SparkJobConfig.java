package com.github.hotlist.spark.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Runtime configuration for the Spark weekly/monthly/yearly GitHub ranking job.
 * Supports `--config <path.properties>` with CLI flag overrides.
 */
public class SparkJobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String period = "all";
    private String anchorDate = "";
    private String weekMode = "iso";
    private String timezone = "Asia/Shanghai";

    private String inputDwdPath = "hdfs://localhost:8020/data/github/dwd";
    private String dwsPath = "";
    private String outputAdsPath = "hdfs://localhost:8020/data/github/ads";
    private String outputFormat = "parquet";
    private boolean useDws = true;

    private int topN = 50;
    private int yearTopN = 100;
    private int risingTopN = 20;
    private int topicTopN = 20;
    private boolean excludeBots = true;
    private boolean dualBotMode = true;
    private String master = "";

    private String mysqlUrl = "";
    private String mysqlUser = "root";
    private String mysqlPassword = "";

    public static SparkJobConfig fromArgs(String[] args) throws IOException {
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

        SparkJobConfig cfg = new SparkJobConfig();
        cfg.period = getStr(merged, "period", cfg.period).toLowerCase();
        cfg.timezone = getStr(merged, "timezone", cfg.timezone);
        String defaultAnchor = LocalDate.now(ZoneId.of(cfg.timezone)).toString();
        cfg.anchorDate = getStr(merged, "anchor-date", defaultAnchor);
        cfg.weekMode = getStr(merged, "week-mode", cfg.weekMode).toLowerCase();

        cfg.inputDwdPath = trimTrailingSlash(getStr(merged, "input-dwd-path", cfg.inputDwdPath));
        String explicitDws = getStr(merged, "dws-path", "");
        cfg.dwsPath = trimTrailingSlash(explicitDws.isBlank() ? deriveDwsPath(cfg.inputDwdPath) : explicitDws);
        cfg.outputAdsPath = trimTrailingSlash(getStr(merged, "output-ads-path", cfg.outputAdsPath));
        cfg.outputFormat = getStr(merged, "output-format", cfg.outputFormat).toLowerCase();
        cfg.useDws = getBool(merged, "use-dws", cfg.useDws);

        cfg.topN = getInt(merged, "top-n", cfg.topN);
        cfg.yearTopN = getInt(merged, "year-top-n", cfg.yearTopN);
        cfg.risingTopN = getInt(merged, "rising-top-n", cfg.risingTopN);
        cfg.topicTopN = getInt(merged, "topic-top-n", cfg.topicTopN);
        cfg.excludeBots = getBool(merged, "exclude-bots", cfg.excludeBots);
        cfg.dualBotMode = getBool(merged, "dual-bot-mode", cfg.dualBotMode);
        cfg.master = getStr(merged, "master", cfg.master);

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
        if (!"all".equals(period) && !"week".equals(period) && !"month".equals(period) && !"year".equals(period)) {
            throw new IllegalArgumentException("Invalid --period: " + period + " (expected all|week|month|year)");
        }
        if (!"iso".equals(weekMode) && !"rolling7".equals(weekMode)) {
            throw new IllegalArgumentException("Invalid --week-mode: " + weekMode + " (expected iso|rolling7)");
        }
        if (!"parquet".equals(outputFormat) && !"json".equals(outputFormat)) {
            throw new IllegalArgumentException("Invalid --output-format: " + outputFormat + " (expected parquet|json)");
        }
        LocalDate.parse(anchorDate);
        if (topN < 1 || yearTopN < 1 || risingTopN < 1 || topicTopN < 1) {
            throw new IllegalArgumentException("--top-n, --year-top-n, --rising-top-n, and --topic-top-n must be >= 1");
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

    private static String deriveDwsPath(String dwdPath) {
        if (dwdPath != null && dwdPath.endsWith("/dwd")) {
            return dwdPath.substring(0, dwdPath.length() - 4) + "/dws";
        }
        return "hdfs://localhost:8020/data/github/dws";
    }

    public String getPeriod() { return period; }
    public String getAnchorDate() { return anchorDate; }
    public String getWeekMode() { return weekMode; }
    public String getTimezone() { return timezone; }
    public String getInputDwdPath() { return inputDwdPath; }
    public String getDwsPath() { return dwsPath; }
    public String getOutputAdsPath() { return outputAdsPath; }
    public String getOutputFormat() { return outputFormat; }
    public boolean isUseDws() { return useDws; }
    public int getTopN() { return topN; }
    public int getYearTopN() { return yearTopN; }
    public int getRisingTopN() { return risingTopN; }
    public int getTopicTopN() { return topicTopN; }
    public boolean isExcludeBots() { return excludeBots; }
    public boolean isDualBotMode() { return dualBotMode; }
    public String getMaster() { return master; }
    public String getMysqlUrl() { return mysqlUrl; }
    public String getMysqlUser() { return mysqlUser; }
    public String getMysqlPassword() { return mysqlPassword; }
}
