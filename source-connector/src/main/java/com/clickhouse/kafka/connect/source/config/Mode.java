package com.clickhouse.kafka.connect.source.config;

import java.util.Locale;

/** What the connector reads: the existing rows, the rows inserted from now on, or both. */
public enum Mode {
    SNAPSHOT,
    INCREMENTAL,
    SNAPSHOT_THEN_INCREMENTAL;

    public String configValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static Mode of(String value) {
        return valueOf(value.toUpperCase(Locale.ROOT));
    }
}
