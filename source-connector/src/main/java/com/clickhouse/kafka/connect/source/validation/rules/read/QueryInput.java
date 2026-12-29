package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.ArrayList;
import java.util.List;

/** A unit about to be read, with the table's sort key as the server prints it. */
public final class QueryInput {

    private final ReadUnit unit;
    private final List<String> sortKey;

    public QueryInput(ReadUnit unit, List<String> sortKey) {
        this.unit = unit;
        this.sortKey = sortKey;
    }

    ReadUnit unit() {
        return unit;
    }

    List<String> sortKey() {
        return sortKey;
    }

    /** The key values the stored plan brings: the equal-to key, or the bounds. */
    List<List<String>> keyValues() {
        KeyRange range = unit.range();
        List<List<String>> values = new ArrayList<>();
        range.equalToKey().ifPresent(values::add);
        if (range.equalToKey().isEmpty()) {
            range.lower().ifPresent(values::add);
            range.upper().ifPresent(values::add);
        }
        return values;
    }
}
