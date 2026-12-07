package com.github.hotlist.flink.cleaner;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Stateless utility methods for normalizing, validating, and enriching GitHub streaming records.
 */
public final class DataCleaningUtils {

    private static final DateTimeFormatter ISO_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneId.of("UTC"));
    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter HR_FORMATTER = DateTimeFormatter.ofPattern("HH");

    private static final Set<String> KNOWN_BOTS = Set.of(
            "dependabot",
            "renovate",
            "github-actions",
            "codecov",
            "mergify",
            "allcontributors",
            "snyk-bot",
            "imgbot"
    );

    private DataCleaningUtils() {}

    public static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        mapper.disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);
        return mapper;
    }

    public static String cleanSingleLineText(String input, int maxLen) {
        if (input == null) {
            return "";
        }
        String collapsed = input
                .replace('\r', ' ')
                .replace('\n', ' ')
                .replace('\t', ' ')
                .replaceAll("\\s+", " ")
                .trim();
        if (maxLen > 0 && collapsed.length() > maxLen) {
            return collapsed.substring(0, maxLen).trim();
        }
        return collapsed;
    }

    public static String[] splitRepoName(String repoName) {
        if (repoName == null) {
            return null;
        }
        String trimmed = repoName.trim();
        int slash = trimmed.indexOf('/');
        if (slash <= 0 || slash >= trimmed.length() - 1) {
            return null;
        }
        String owner = trimmed.substring(0, slash).trim();
        String shortName = trimmed.substring(slash + 1).trim();
        if (owner.isEmpty() || shortName.isEmpty() || shortName.contains("/")) {
            return null;
        }
        return new String[]{owner, shortName};
    }

    public static String classifyEventCategory(String eventType) {
        if (eventType == null) {
            return "OTHER";
        }
        return switch (eventType) {
            case "WatchEvent", "ForkEvent" -> "ENGAGEMENT";
            case "PushEvent", "CreateEvent", "DeleteEvent", "CommitCommentEvent" -> "CODE";
            case "PullRequestEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent",
                 "IssuesEvent", "IssueCommentEvent" -> "COLLABORATION";
            case "ReleaseEvent", "PublicEvent" -> "RELEASE";
            default -> "OTHER";
        };
    }

    public static boolean isBotAccount(String login) {
        if (login == null || login.isBlank()) {
            return false;
        }
        String lower = login.trim().toLowerCase(Locale.ROOT);
        if (lower.endsWith("[bot]") || lower.endsWith("-bot") || lower.endsWith("_bot")) {
            return true;
        }
        return KNOWN_BOTS.contains(lower);
    }

    public static String extractBranchOrTag(String ref) {
        if (ref == null || ref.isBlank()) {
            return "";
        }
        String trimmed = ref.trim();
        if (trimmed.startsWith("refs/heads/")) {
            return trimmed.substring("refs/heads/".length());
        }
        if (trimmed.startsWith("refs/tags/")) {
            return trimmed.substring("refs/tags/".length());
        }
        return trimmed;
    }

    public static double defaultHeatWeight(String eventType) {
        if (eventType == null) {
            return 1.0;
        }
        return switch (eventType) {
            case "WatchEvent" -> 3.0;
            case "ForkEvent" -> 4.0;
            case "ReleaseEvent" -> 3.5;
            case "PullRequestEvent" -> 2.5;
            case "IssuesEvent", "PushEvent" -> 1.5;
            case "CreateEvent" -> 1.2;
            case "IssueCommentEvent" -> 1.0;
            default -> 1.0;
        };
    }

    public static List<String> normalizeTopics(List<String> topics) {
        if (topics == null || topics.isEmpty()) {
            return List.of();
        }
        Set<String> deduped = new LinkedHashSet<>();
        for (String topic : topics) {
            if (topic == null) {
                continue;
            }
            String normalized = topic.trim().toLowerCase(Locale.ROOT);
            if (!normalized.isEmpty()) {
                deduped.add(normalized);
            }
        }
        return new ArrayList<>(deduped);
    }

    public static String normalizeLanguage(String language) {
        if (language == null || language.isBlank()) {
            return "Unknown";
        }
        return language.trim();
    }

    public static String normalizeLicense(String licenseSpdx) {
        if (licenseSpdx == null || licenseSpdx.isBlank() || "NOASSERTION".equalsIgnoreCase(licenseSpdx.trim())) {
            return "None";
        }
        return licenseSpdx.trim();
    }

    public static long parseIsoToEpochMs(String iso) {
        if (iso == null || iso.isBlank()) {
            return -1L;
        }
        try {
            return Instant.parse(iso.trim()).toEpochMilli();
        } catch (Exception ignored) {
            return -1L;
        }
    }

    public static String formatUtcIso(long epochMs) {
        return ISO_UTC.format(Instant.ofEpochMilli(epochMs));
    }

    public static String computePartitionDt(long epochMs, ZoneId zone) {
        return DT_FORMATTER.withZone(zone).format(Instant.ofEpochMilli(epochMs));
    }

    public static String computePartitionHr(long epochMs, ZoneId zone) {
        return HR_FORMATTER.withZone(zone).format(Instant.ofEpochMilli(epochMs));
    }

    public static double round4(double value) {
        return Math.round(value * 10000.0) / 10000.0;
    }

    public static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
