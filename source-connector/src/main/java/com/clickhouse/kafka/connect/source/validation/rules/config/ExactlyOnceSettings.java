package com.clickhouse.kafka.connect.source.validation.rules.config;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Kafka Connect settings that the connector doesn't own but that decide whether records can be lost
 * or duplicated. Defaults are Connect's own.
 */
public final class ExactlyOnceSettings {

    static final String EOS_REQUIRED =
            "exactly.once.support must be \"required\": this connector only runs exactly-once";
    static final String CONNECTOR_BOUNDARY =
            "transaction.boundary must be \"connector\": the connector commits after each whole unit";
    static final String NO_TOLERANCE_ALL =
            "errors.tolerance=all can drop records silently and is not allowed";
    static final String UNLIMITED_RETRY =
            "on Kafka Connect below 4.0, set errors.retry.timeout=-1 (KAFKA-18073)";

    private ExactlyOnceSettings() {}

    /** Error messages by setting name; empty when the settings are safe. */
    public static Map<String, List<String>> errors(
            Map<String, String> props, String workerVersion) {
        Map<String, List<String>> errors = new LinkedHashMap<>();
        if (!"required".equals(normalized(props, "exactly.once.support", "requested"))) {
            add(errors, "exactly.once.support", EOS_REQUIRED);
        }
        if (!"connector".equals(normalized(props, "transaction.boundary", "poll"))) {
            add(errors, "transaction.boundary", CONNECTOR_BOUNDARY);
        }
        // A dropped record still moves the committed offset past its row.
        if ("all".equals(props.getOrDefault("errors.tolerance", "none"))) {
            add(errors, "errors.tolerance", NO_TOLERANCE_ALL);
        }
        // Connect below 4.0 can drop a record on a converter retry unless retries are unlimited.
        if (!WorkerVersion.isAtLeast4(workerVersion)
                && !"-1".equals(props.getOrDefault("errors.retry.timeout", "0").trim())) {
            add(errors, "errors.retry.timeout", UNLIMITED_RETRY);
        }
        for (String alias : aliases(props.get("transforms"))) {
            Optional<String> refusal = TransformAllowlist.refusal(alias, props);
            refusal.ifPresent(message -> add(errors, "transforms", message));
        }
        return errors;
    }

    // Connect reads these two settings case-insensitively and trimmed.
    private static String normalized(Map<String, String> props, String key, String defaultValue) {
        return props.getOrDefault(key, defaultValue).trim().toLowerCase(Locale.ROOT);
    }

    private static List<String> aliases(String transforms) {
        if (transforms == null || transforms.isBlank()) {
            return List.of();
        }
        return Arrays.stream(transforms.split(","))
                .map(String::trim)
                .filter(a -> !a.isEmpty())
                .collect(Collectors.toList());
    }

    private static void add(Map<String, List<String>> errors, String key, String message) {
        errors.computeIfAbsent(key, k -> new ArrayList<>()).add(message);
    }
}
