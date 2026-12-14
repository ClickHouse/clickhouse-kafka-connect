package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * The frozen plan of one partition's sweep: the closed set of blocks it covers and the key-range
 * units it is read in. Once a unit of the plan is committed, the plan never changes.
 */
public final class Plan {

    /** Keeps one plan entry well under the offset size cap. */
    public static final int MAX_UNITS = 2048;

    private final String partition;
    private final int sweep;
    private final int index;
    private final IntervalSet closedSet;
    private final List<List<String>> keyColumns;
    private final List<Unit> units;
    private final Map<String, String> partFingerprints;

    private Plan(
            String partition,
            int sweep,
            int index,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<Unit> units,
            Map<String, String> partFingerprints) {
        this.partition = partition;
        this.sweep = sweep;
        this.index = index;
        this.closedSet = closedSet;
        this.keyColumns = keyColumns;
        this.units = units;
        this.partFingerprints = partFingerprints;
    }

    /**
     * @param keyColumns the sort-key columns as {@code [name, ClickHouse type]} pairs
     * @param partFingerprints {@code hash_of_all_files} of the parts the plan was made from
     */
    public static Plan of(
            String partition,
            int sweep,
            int index,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<Unit> units,
            Map<String, String> partFingerprints) {
        if (units.size() > MAX_UNITS) {
            throw new IllegalArgumentException(
                    units.size() + " units in one plan; at most " + MAX_UNITS);
        }
        if (sweep < 0 || index < 0) {
            throw new IllegalArgumentException("sweep " + sweep + ", plan index " + index);
        }
        return new Plan(
                Objects.requireNonNull(partition),
                sweep,
                index,
                Objects.requireNonNull(closedSet),
                keyColumns.stream().map(List::copyOf).collect(Collectors.toUnmodifiableList()),
                List.copyOf(units),
                new TreeMap<>(partFingerprints));
    }

    public String partition() {
        return partition;
    }

    public int sweep() {
        return sweep;
    }

    public int index() {
        return index;
    }

    public IntervalSet closedSet() {
        return closedSet;
    }

    public List<List<String>> keyColumns() {
        return keyColumns;
    }

    public List<Unit> units() {
        return units;
    }

    public Map<String, String> partFingerprints() {
        return Collections.unmodifiableMap(partFingerprints);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof Plan)) {
            return false;
        }
        Plan other = (Plan) o;
        return sweep == other.sweep
                && index == other.index
                && partition.equals(other.partition)
                && closedSet.equals(other.closedSet)
                && keyColumns.equals(other.keyColumns)
                && units.equals(other.units)
                && partFingerprints.equals(other.partFingerprints);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, sweep, index, closedSet, units);
    }

    @Override
    public String toString() {
        return "plan " + partition + "/" + sweep + "/" + index + " (" + units.size() + " units)";
    }

    /** One unit of a plan: a tile read whole, or a stream read in row-identity order. */
    public static final class Unit {

        public enum Kind {
            TILE,
            STREAM
        }

        private final int index;
        private final Kind kind;
        private final KeyRange range;
        private final String extraPredicate; // null when there is none
        private final long estimatedRows;

        private Unit(
                int index, Kind kind, KeyRange range, String extraPredicate, long estimatedRows) {
            this.index = index;
            this.kind = kind;
            this.range = range;
            this.extraPredicate = extraPredicate;
            this.estimatedRows = estimatedRows;
        }

        public static Unit tile(int index, KeyRange range, long estimatedRows) {
            return new Unit(index, Kind.TILE, range, null, estimatedRows);
        }

        /** A tile with an extra predicate, e.g. for NULL or NaN key values no range covers. */
        public static Unit tile(
                int index, KeyRange range, String extraPredicate, long estimatedRows) {
            return new Unit(
                    index, Kind.TILE, range, Objects.requireNonNull(extraPredicate), estimatedRows);
        }

        public static Unit stream(int index, KeyRange range, long estimatedRows) {
            return new Unit(index, Kind.STREAM, range, null, estimatedRows);
        }

        static Unit of(
                int index, Kind kind, KeyRange range, String extraPredicate, long estimatedRows) {
            return new Unit(index, kind, range, extraPredicate, estimatedRows);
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
            if (!(o instanceof Unit)) {
                return false;
            }
            Unit other = (Unit) o;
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
}
