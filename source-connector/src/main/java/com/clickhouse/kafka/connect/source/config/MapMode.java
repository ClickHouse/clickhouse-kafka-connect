package com.clickhouse.kafka.connect.source.config;

import java.util.Locale;

/** How a Map column is sent: as a map that fails on duplicate keys, or as a list of entries. */
public enum MapMode {
    STRICT,
    ENTRIES;

    public String configValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static MapMode of(String value) {
        return valueOf(value.toUpperCase(Locale.ROOT));
    }
}
