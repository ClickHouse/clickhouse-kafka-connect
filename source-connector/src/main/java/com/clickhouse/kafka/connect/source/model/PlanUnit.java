package com.clickhouse.kafka.connect.source.model;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/** One unit of a plan: a tile read whole, or a stream read in row-identity order. */
public final class PlanUnit {

    public enum Kind {
        TILE,
        STREAM
    }

    private final int index;
    private final Kind kind;
    private final KeyRange range;
    private final String extraPredicate; // null when there is none
    private final long estimatedRows;

    private PlanUnit(
            int index, Kind kind, KeyRange range, String extraPredicate, long estimatedRows) {
        this.index = index;
        this.kind = kind;
        this.range = range;
        this.extraPredicate = extraPredicate;
        this.estimatedRows = estimatedRows;
    }

    public static PlanUnit tile(int index, KeyRange range, long estimatedRows) {
        return new PlanUnit(index, Kind.TILE, range, null, estimatedRows);
    }

    /** A tile with an extra predicate, e.g. for NULL or NaN key values no range covers. */
    public static PlanUnit tile(
            int index, KeyRange range, String extraPredicate, long estimatedRows) {
        return new PlanUnit(
                index, Kind.TILE, range, Objects.requireNonNull(extraPredicate), estimatedRows);
    }

    public static PlanUnit stream(int index, KeyRange range, long estimatedRows) {
        return new PlanUnit(index, Kind.STREAM, range, null, estimatedRows);
    }

    public int index() {
        return index;
    }

    public Kind kind() {
        return kind;
    }

    public KeyRange range() {
        return range;
    }

    public Optional<String> extraPredicate() {
        return Optional.ofNullable(extraPredicate);
    }

    public long estimatedRows() {
        return estimatedRows;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PlanUnit)) {
            return false;
        }
        PlanUnit other = (PlanUnit) o;
        return index == other.index
                && estimatedRows == other.estimatedRows
                && kind == other.kind
                && range.equals(other.range)
                && Objects.equals(extraPredicate, other.extraPredicate);
    }

    @Override
    public int hashCode() {
        return Objects.hash(index, kind, range, extraPredicate, estimatedRows);
    }

    @Override
    public String toString() {
        return kind.name().toLowerCase(Locale.ROOT) + " " + index + " " + range;
    }
}
