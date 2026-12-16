package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.List;
import java.util.Set;

/** A task's committed progress, as read after fencing. */
public final class OffsetsView {

    private final Set<UnitRef> done;
    private final List<String> mismatches;
    private final Set<String> wholeSweeps;

    OffsetsView(Set<UnitRef> done, List<String> mismatches, Set<String> wholeSweeps) {
        this.done = Set.copyOf(done);
        this.mismatches = List.copyOf(mismatches);
        this.wholeSweeps = Set.copyOf(wholeSweeps);
    }

    static String sweepId(String partition, int sweep) {
        return partition + "/" + sweep;
    }

    /** Whether the sweep entry and every plan entry of the partition's sweep are committed. */
    public boolean sweepCommitted(String partition, int sweep) {
        return wholeSweeps.contains(sweepId(partition, sweep));
    }

    public boolean done(UnitRef unit) {
        return done.contains(unit);
    }

    /** Whether any unit of the partition's sweep is committed under this task's plans. */
    public boolean anyDone(String partition, int sweep) {
        return done.stream()
                .anyMatch(u -> u.plan().partition().equals(partition) && u.plan().sweep() == sweep);
    }

    /** Units committed under another plan than this task's: its config is stale. */
    public List<String> mismatches() {
        return mismatches;
    }
}
