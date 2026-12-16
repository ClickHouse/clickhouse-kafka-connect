package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.Objects;

/** The rows a read returned, and the required blocks it didn't prove covered. */
public final class ReadResult {

    private final List<ReadRow> rows;
    private final IntervalSet missing;

    public ReadResult(List<ReadRow> rows, IntervalSet missing) {
        this.rows = List.copyOf(rows);
        this.missing = Objects.requireNonNull(missing);
    }

    public List<ReadRow> rows() {
        return rows;
    }

    /** Required blocks no counted part holds; the read is retried until this is empty. */
    public IntervalSet missing() {
        return missing;
    }

    public boolean isComplete() {
        return missing.isEmpty();
    }

    @Override
    public String toString() {
        return rows.size() + " rows" + (isComplete() ? "" : ", missing " + missing);
    }
}
