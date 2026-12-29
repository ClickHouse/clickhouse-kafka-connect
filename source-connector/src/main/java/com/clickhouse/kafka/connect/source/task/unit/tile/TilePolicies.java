package com.clickhouse.kafka.connect.source.task.unit.tile;

import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** The task's tile policies. */
public final class TilePolicies {

    private TilePolicies() {}

    /**
     * A task's tile policies: its tiles not yet delivered, the snapshot's, then the catch-up
     * rounds', read from the parts that hold them.
     *
     * @param activeParts the table's active parts, which a round's tiles are read from
     * @param awaitsCarrier whether a plan's sweep still needs a unit to carry its entries: its
     *     tiles are then handed out one at a time
     */
    public static List<UnitPolicy> forTask(
            List<UnitRef> pendingTiles,
            Supplier<List<Part>> activeParts,
            Predicate<Plan> awaitsCarrier) {
        List<UnitRef> snapshot = new ArrayList<>();
        List<UnitRef> rounds = new ArrayList<>();
        for (UnitRef tile : pendingTiles) {
            (Plan.isRound(tile.plan().sweep()) ? rounds : snapshot).add(tile);
        }
        return List.of(
                new SnapshotTilePolicy(snapshot, awaitsCarrier),
                new CatchUpTilePolicy(rounds, activeParts, awaitsCarrier));
    }
}
