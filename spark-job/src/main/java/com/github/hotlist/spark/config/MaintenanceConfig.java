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
 * Runtime configuration for {@code GitHubHdfsMaintenanceJob} (orphan .inprogress cleanup,
 * DWS daily materialization, lossless DWD compaction, layered TTL purge, and stale Flink checkpoint cleanup).
 */
public class MaintenanceConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String dwdPath = "hdfs://localhost:8020/data/github/dwd";
    private String dwsPath = "";
    private String adsPath = "hdfs://localhost:8020/data/github/ads";
    private String checkpointDir = "hdfs://localhost:8020/flink/checkpoints/github-cleaner";
    private String flinkRestUrl = "";
    private String timezone = "Asia/Shanghai";
    private String anchorDate = "";

    private int dwdRetentionDays = 35;
    private int dirtyRetentionDays = 14;
    private int dwsRetentionDays = 1095;
    private int adsDailyRetentionDays = 90;
    private int checkpointRetentionDays = 3;
    private int orphanInprogressHours = 24;

    private boolean compactDwd = true;
    private boolean buildDws = true;
    private boolean dryRun = false;
    private String master = "";

    public static MaintenanceConfig fromArgs(String[] args) throws IOException {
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

        MaintenanceConfig cfg = new MaintenanceConfig();
        cfg.dwdPath = trimTrailingSlash(getStr(merged, "dwd-path", cfg.dwdPath));
        String explicitDws = getStr(merged, "dws-path", "");
        cfg.dwsPath = trimTrailingSlash(explicitDws.isBlank() ? deriveDwsPath(cfg.dwdPath) : explicitDws);
        cfg.adsPath = trimTrailingSlash(getStr(merged, "ads-path", cfg.adsPath));
        cfg.checkpointDir = trimTrailingSlash(getStr(merged, "checkpoint-dir", cfg.checkpointDir));
        cfg.flinkRestUrl = trimTrailingSlash(getStr(merged, "flink-rest-url", cfg.flinkRestUrl));
        cfg.timezone = getStr(merged, "timezone", cfg.timezone);
        String defaultAnchor = LocalDate.now(ZoneId.of(cfg.timezone)).toString();
        cfg.anchorDate = getStr(merged, "anchor-date", defaultAnchor);

        cfg.dwdRetentionDays = getInt(merged, "dwd-retention-days", cfg.dwdRetentionDays);
        cfg.dirtyRetentionDays = getInt(merged, "dirty-retention-days", cfg.dirtyRetentionDays);
        cfg.dwsRetentionDays = getInt(merged, "dws-retention-days", cfg.dwsRetentionDays);
        cfg.adsDailyRetentionDays = getInt(merged, "ads-daily-retention-days", cfg.adsDailyRetentionDays);
        cfg.checkpointRetentionDays = getInt(merged, "checkpoint-retention-days", cfg.checkpointRetentionDays);
        cfg.orphanInprogressHours = getInt(merged, "orphan-inprogress-hours", cfg.orphanInprogressHours);

        cfg.compactDwd = getBool(merged, "compact-dwd", cfg.compactDwd);
        cfg.buildDws = getBool(merged, "build-dws", cfg.buildDws);
        cfg.dryRun = getBool(merged, "dry-run", cfg.dryRun);
        cfg.master = getStr(merged, "master", cfg.master);

        LocalDate.parse(cfg.anchorDate);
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

    private static String deriveDwsPath(String dwdPath) {
        if (dwdPath != null && dwdPath.endsWith("/dwd")) {
            return dwdPath.substring(0, dwdPath.length() - 4) + "/dws";
        }
        return "hdfs://localhost:8020/data/github/dws";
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

    public String getDwdPath() { return dwdPath; }
    public String getDwsPath() { return dwsPath; }
    public String getAdsPath() { return adsPath; }
    public String getCheckpointDir() { return checkpointDir; }
    public String getFlinkRestUrl() { return flinkRestUrl; }
    public String getTimezone() { return timezone; }
    public String getAnchorDate() { return anchorDate; }
    public LocalDate getAnchorLocalDate() { return LocalDate.parse(anchorDate); }
    public int getDwdRetentionDays() { return dwdRetentionDays; }
    public int getDirtyRetentionDays() { return dirtyRetentionDays; }
    public int getDwsRetentionDays() { return dwsRetentionDays; }
    public int getAdsDailyRetentionDays() { return adsDailyRetentionDays; }
    public int getCheckpointRetentionDays() { return checkpointRetentionDays; }
    public int getOrphanInprogressHours() { return orphanInprogressHours; }
    public boolean isCompactDwd() { return compactDwd; }
    public boolean isBuildDws() { return buildDws; }
    public boolean isDryRun() { return dryRun; }
    public String getMaster() { return master; }
}
