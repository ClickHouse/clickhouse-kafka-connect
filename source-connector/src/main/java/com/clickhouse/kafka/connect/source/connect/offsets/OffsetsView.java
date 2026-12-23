package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.List;
import java.util.Set;

/** A task's committed progress, as read after fencing. */
public final class OffsetsView {

    private final Set<UnitRef> done;
    private final List<String> mismatches;
    private final Set<String> wholeSweeps;
    private final Set<String> startedSweeps;

    OffsetsView(
            Set<UnitRef> done,
            List<String> mismatches,
            Set<String> wholeSweeps,
            Set<String> startedSweeps) {
        this.done = Set.copyOf(done);
        this.mismatches = List.copyOf(mismatches);
        this.wholeSweeps = Set.copyOf(wholeSweeps);
        this.startedSweeps = Set.copyOf(startedSweeps);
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

    /**
     * Whether any unit of the partition's sweep is committed under the plans this task's sweep
     * names, whether it holds that plan or not.
     */
    public boolean anyDone(String partition, int sweep) {
        return startedSweeps.contains(sweepId(partition, sweep));
    }

    /** Units committed under another plan than this task's: its config is stale. */
    public List<String> mismatches() {
        return mismatches;
    }
}
