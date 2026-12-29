package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import java.util.List;

/** The task's slot policies. */
public final class SlotPolicies {

    private SlotPolicies() {}

    /**
     * A task's slot policies: the new blocks of its slots, fresh first, huge ones in key slices
     * with the tiles, and merged-away last.
     */
    public static List<UnitPolicy> forTask(SlotSources sources) {
        SlotScanner scanner = new SlotScanner(sources);
        return List.of(
                new SlotPolicy(UnitKind.INCREMENTAL_FRESH, scanner),
                new SlotPolicy(UnitKind.INCREMENTAL_MERGED_AWAY, scanner),
                new SlicePolicy(scanner));
    }
}
