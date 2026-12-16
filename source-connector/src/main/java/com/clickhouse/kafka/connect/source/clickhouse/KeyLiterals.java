package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import java.util.Optional;

/** A sort-key value, as {@code toString} printed it, written as a literal the plan rules accept. */
final class KeyLiterals {

    private KeyLiterals() {}

    /** Empty when the value can't start a tile: a type that isn't cut on, NaN or infinity. */
    static Optional<String> of(KeyColumnType type, String value) {
        if (value == null || !type.cuttable()) {
            return Optional.empty();
        }
        if (type.numeric()) {
            return KeyColumnType.PLAIN_NUMBER.matcher(value).matches()
                    ? Optional.of(value)
                    : Optional.empty();
        }
        return Optional.of("'" + SQLUtils.escapeSingleQuotes(value) + "'");
    }
}
