package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.List;
import java.util.Objects;

/**
 * Every plan of one partition's sweep, by the hash it is stored under, in plan-index order. A task
 * checks its sweeps against the offsets whole, but holds only some of their plans.
 */
public final class SweepHashes {

    private final String partition;
    private final int sweep;
    private final List<String> hashes;

    /**
     * @throws IllegalArgumentException if there is no hash
     */
    public SweepHashes(String partition, int sweep, List<String> hashes) {
        if (hashes.isEmpty()) {
            throw new IllegalArgumentException("a sweep has a plan");
        }
        this.partition = Objects.requireNonNull(partition);
        this.sweep = sweep;
        this.hashes = List.copyOf(hashes);
    }

    public String partition() {
        return partition;
    }

    public int sweep() {
        return sweep;
    }

    /** The plan hashes, by plan index; their count is the sweep's plan count. */
    public List<String> hashes() {
        return hashes;
    }

    /**
     * Whether the sweep is named in the offsets by a sweep entry, which its first committed unit
     * carries with every plan entry: a sweep of several plans, and every catch-up round, so a round
     * is found by probing one key.
     */
    public boolean namedByEntry() {
        return hashes.size() > 1 || Plan.isRound(sweep);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof SweepHashes)) {
            return false;
        }
        SweepHashes other = (SweepHashes) o;
        return sweep == other.sweep
                && partition.equals(other.partition)
                && hashes.equals(other.hashes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, sweep, hashes);
    }

    @Override
    public String toString() {
        return partition + "/" + sweep + " " + hashes;
    }
}
