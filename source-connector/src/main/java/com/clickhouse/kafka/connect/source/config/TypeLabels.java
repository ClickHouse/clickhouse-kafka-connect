package com.clickhouse.kafka.connect.source.config;

import java.util.Locale;

/** Which logical-type names the record schemas use for timestamps, UUIDs, decimals and so on. */
public enum TypeLabels {
    DEBEZIUM,
    CLICKHOUSE;

    public String configValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static TypeLabels of(String value) {
        return valueOf(value.toUpperCase(Locale.ROOT));
    }
}
