package com.clickhouse.kafka.connect.source.config;

import java.util.Locale;

/** How UInt64 and 128/256-bit integers are sent: as exact decimals, or as strings. */
public enum BigIntMode {
    DECIMAL,
    STRING;

    public String configValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static BigIntMode of(String value) {
        return valueOf(value.toUpperCase(Locale.ROOT));
    }
}
