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

    /**
     * The last catch-up round of a partition: every task probes each round at start, so a partition
     * has at most this many over the life of the offsets.
     */
    public static final int LAST_ROUND = 63;

    /** A catch-up round is one plan of at most this many units. */
    public static final int MAX_ROUND_UNITS = 255;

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
        if (sweep < 0 || index < 0 || sweep > LAST_ROUND) {
            throw new IllegalArgumentException("sweep " + sweep + ", plan index " + index);
        }
        if (isRound(sweep) && (index > 0 || units.size() > MAX_ROUND_UNITS)) {
            throw new IllegalArgumentException(
                    "catch-up round "
                            + sweep
                            + " is one plan of at most "
                            + MAX_ROUND_UNITS
                            + " units, not plan "
                            + index
                            + " of "
                            + units.size());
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

    /** Whether the sweep is a catch-up round rather than the snapshot. */
    public static boolean isRound(int sweep) {
        return sweep != SNAPSHOT_SWEEP;
    }

    /** How many plan indexes of a sweep a reader probes: a round has one. */
    public static int plansToProbe(int sweep) {
        return isRound(sweep) ? 1 : MAX_PLANS_PER_SWEEP;
    }

    /** How many unit keys of each plan index of a sweep a reader probes. */
    public static int unitsToProbe(int sweep) {
        return isRound(sweep) ? MAX_ROUND_UNITS + 1 : MAX_UNITS;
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

    /** The plan's key expressions, as its key ranges compare them. */
    public static List<String> keyColumns(Plan plan) {
        return plan.keyColumns().stream().map(c -> c.get(0)).collect(Collectors.toList());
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
