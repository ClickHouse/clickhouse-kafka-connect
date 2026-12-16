package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.List;
import java.util.Set;

/** A task's committed progress, as read after fencing. */
public final class OffsetsView {

    private final Set<UnitRef> done;
    private final List<String> mismatches;

    OffsetsView(Set<UnitRef> done, List<String> mismatches) {
        this.done = Set.copyOf(done);
        this.mismatches = List.copyOf(mismatches);
    }

    public boolean done(UnitRef unit) {
        return done.contains(unit);
    }

    /** Units committed under another plan than this task's: its config is stale. */
    public List<String> mismatches() {
        return mismatches;
    }
}
