package com.clickhouse.kafka.connect.source.model;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * The frozen plan of one partition's sweep: the closed set of blocks it covers and the key-range
 * units it is read in. Once a unit of the plan is committed, the plan never changes.
 */
public final class Plan {

    /** Keeps one plan entry well under the offset size cap. */
    public static final int MAX_UNITS = 2048;

    /**
     * Plans of one partition's sweep: every task probes each of them at start, so they are bounded
     * (about 2.9 billion rows at W = 100,000).
     */
    public static final int MAX_PLANS_PER_SWEEP = 16;

    /** The sweep number of the snapshot; catch-up rounds number theirs from 1. */
    public static final int SNAPSHOT_SWEEP = 0;

    private final String partition;
    private final int sweep;
    private final int index;
    private final IntervalSet closedSet;
    private final List<List<String>> keyColumns;
    private final List<PlanUnit> units;
    private final Map<String, String> partFingerprints;

    private Plan(
            String partition,
            int sweep,
            int index,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<PlanUnit> units,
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
            List<PlanUnit> units,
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

    public List<PlanUnit> units() {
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
}
