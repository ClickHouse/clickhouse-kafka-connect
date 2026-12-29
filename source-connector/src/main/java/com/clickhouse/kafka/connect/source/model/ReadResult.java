package com.clickhouse.kafka.connect.source.model;

import java.util.Collection;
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

    /**
     * The rows of a read of {@code unit}, missing the required blocks none of {@code parts} holds.
     * A part counts once, whether it sent a marker, rows, or both.
     */
    public static ReadResult of(ReadUnit unit, List<ReadRow> rows, Collection<PartName> parts) {
        return new ReadResult(rows, missing(unit, parts));
    }

    /** The required blocks of {@code unit} none of {@code parts} holds. */
    public static IntervalSet missing(ReadUnit unit, Collection<PartName> parts) {
        IntervalSet covered = IntervalSet.empty();
        for (PartName part : parts) {
            covered = covered.union(part.blocks());
        }
        return unit.requiredBlocks().minus(covered);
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
