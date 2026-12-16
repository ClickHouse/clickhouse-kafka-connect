package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import java.util.Optional;
import java.util.regex.Pattern;

/** A sort-key value, as {@code toString} printed it, written as a literal the plan rules accept. */
final class KeyLiterals {

    private static final Pattern INTEGER = Pattern.compile("-?\\d+");
    private static final long NANOS = 1_000_000_000L;

    private KeyLiterals() {}

    // 1792888200500000000 → 1792888200.500000000, -1250000000 → -1.250000000
    private static String seconds(long nanos) {
        String sign = nanos < 0 ? "-" : "";
        long abs = Math.abs(nanos);
        return sign + (abs / NANOS) + "." + String.format("%09d", abs % NANOS);
    }

    /** Empty when the value can't start a tile: a type that isn't cut on, NaN or infinity. */
    static Optional<String> of(KeyColumnType type, String value) {
        if (value == null || !type.cuttable()) {
            return Optional.empty();
        }
        if (type.epochSeconds()) {
            return INTEGER.matcher(value).matches() ? Optional.of(value) : Optional.empty();
        }
        if (type.epochNanos()) {
            return INTEGER.matcher(value).matches()
                    ? Optional.of(seconds(Long.parseLong(value)))
                    : Optional.empty();
        }
        if (type.numeric()) {
            return KeyColumnType.PLAIN_NUMBER.matcher(value).matches()
                    ? Optional.of(value)
                    : Optional.empty();
        }
        return Optional.of("'" + SQLUtils.escapeSingleQuotes(value) + "'");
    }
}
