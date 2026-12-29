package com.clickhouse.kafka.connect.source.validation.rules.config;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/** The connector's properties with the version of the Kafka Connect worker running it. */
public final class ConnectorSettings {

    private final Map<String, String> props;
    private final String workerVersion;

    public ConnectorSettings(Map<String, String> props, String workerVersion) {
        // Connect passes null values through, so this isn't Map.copyOf
        this.props = Collections.unmodifiableMap(new HashMap<>(props));
        this.workerVersion = workerVersion;
    }

    /** Each configured transform, in the order Connect applies them. */
    public List<Transform> transforms() {
        String transforms = props.get("transforms");
        if (transforms == null || transforms.isBlank()) {
            return List.of();
        }
        return Arrays.stream(transforms.split(","))
                .map(String::trim)
                .filter(alias -> !alias.isEmpty())
                .map(alias -> new Transform(alias, props))
                .collect(Collectors.toUnmodifiableList());
    }

    // the key is null without key columns, whatever the key converter
    boolean hasKeyColumns() {
        return Arrays.stream(get(SourceConfig.RECORD_KEY_COLUMNS, "").split(","))
                .anyMatch(c -> !c.isBlank());
    }

    // a missing or malformed URL is reported by the config itself
    boolean tlsWithoutHttps() {
        // Connect passes null values through
        String url = String.valueOf(props.get(SourceConfig.URL)).trim().toLowerCase(Locale.ROOT);
        String trustStore = props.get(SourceConfig.TRUST_STORE_LOCATION);
        boolean tls =
                "true".equalsIgnoreCase(String.valueOf(props.get(SourceConfig.SSL)).trim())
                        || (trustStore != null && !trustStore.isBlank());
        return tls && url.startsWith("http://");
    }

    // Connect's own default is poll
    boolean connectorBoundary() {
        return "connector".equals(normalized("transaction.boundary", "poll"));
    }

    String get(String key, String defaultValue) {
        return props.getOrDefault(key, defaultValue);
    }

    // Connect reads exactly.once.support and transaction.boundary case-insensitively and trimmed.
    String normalized(String key, String defaultValue) {
        return get(key, defaultValue).trim().toLowerCase(Locale.ROOT);
    }

    String workerVersion() {
        return workerVersion;
    }
}
