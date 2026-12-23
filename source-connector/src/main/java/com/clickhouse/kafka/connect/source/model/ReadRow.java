package com.clickhouse.kafka.connect.source.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** One row as read: its identity, the part that returned it, and its column values. */
public final class ReadRow {

    private final RowId id;
    private final String part;
    private final List<Object> values;

    /**
     * @param values the column values in the order of the read's {@link ReadShape}, as the client
     *     returned them; may hold nulls
     */
    public ReadRow(RowId id, String part, List<Object> values) {
        this.id = Objects.requireNonNull(id);
        this.part = Objects.requireNonNull(part);
        this.values = Collections.unmodifiableList(new ArrayList<>(values));
    }

    public RowId id() {
        return id;
    }

    public String part() {
        return part;
    }

    public List<Object> values() {
        return values;
    }

    @Override
    public String toString() {
        return id + " from " + part;
    }
}
