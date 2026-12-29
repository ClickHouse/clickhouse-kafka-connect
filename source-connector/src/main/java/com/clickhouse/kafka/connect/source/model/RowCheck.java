package com.clickhouse.kafka.connect.source.model;

import java.util.HashSet;
import java.util.Set;

/**
 * The row being checked, with the unit it was read for and the rows already seen. One instance per
 * read is moved from row to row, so checking a row allocates nothing.
 */
public final class RowCheck {

    private final ReadUnit unit;
    private final Set<RowId> seen = new HashSet<>();
    private ReadRow row;
    private PartName part;

    public RowCheck(ReadUnit unit) {
        this.unit = unit;
    }

    /** Moves to {@code row}, which the server returned from {@code part}. */
    public RowCheck at(ReadRow row, PartName part) {
        this.row = row;
        this.part = part;
        return this;
    }

    public ReadUnit unit() {
        return unit;
    }

    public ReadRow row() {
        return row;
    }

    public PartName part() {
        return part;
    }

    /** Records the row as seen; false if it already was. */
    public boolean markSeen() {
        return seen.add(row.id());
    }
}
