package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The tiles of the catch-up rounds' frozen plans. A round's closed set is a small share of its
 * partition, and ClickHouse prunes no part on a block filter, so each read names the active parts
 * that hold the closed set, looked up again every time the unit is read: a merge since the last
 * attempt shows up as the part that holds the blocks now.
 */
final class CatchUpTilePolicy implements UnitPolicy {

    private final TileQueue tiles;
    private final Supplier<List<Part>> activeParts;

    /**
     * @param activeParts the table's active parts, read again for every read of a unit
     */
    CatchUpTilePolicy(List<UnitRef> pendingTiles, Supplier<List<Part>> activeParts) {
        this.tiles = new TileQueue(UnitKind.CATCH_UP_TILE, pendingTiles);
        this.activeParts = activeParts;
    }

    @Override
    public UnitKind kind() {
        return UnitKind.CATCH_UP_TILE;
    }

    @Override
    public Optional<WorkItem> next() {
        return tiles.next();
    }

    @Override
    public ReadUnit readUnit(WorkItem item) {
        UnitRef tile = tiles.tile(item);
        Plan plan = tile.plan();
        PlanUnit unit = tile.planUnit();
        return ReadUnit.hintedTile(
                plan.partition(),
                plan.closedSet(),
                SnapshotTilePolicy.keyColumns(plan),
                unit.range(),
                unit.extraPredicate().orElse(null),
                holding(plan.partition(), plan.closedSet()));
    }

    private List<String> holding(String partition, IntervalSet closedSet) {
        List<String> parts = new ArrayList<>();
        for (Part part : activeParts.get()) {
            if (part.partitionId().equals(partition)
                    && !closedSet
                            .intersect(IntervalSet.range(part.minBlock(), part.maxBlock()))
                            .isEmpty()) {
                parts.add(part.name());
            }
        }
        return parts;
    }

    @Override
    public Commit commit(WorkItem item, ReadResult result) {
        UnitRef tile = tiles.tile(item);
        return Commit.tile(tile.plan(), tile.unit(), result.rows().size());
    }

    @Override
    public void completed(WorkItem item) {
        tiles.completed(item);
    }

    @Override
    public void postpone(WorkItem item) {
        tiles.postpone(item);
    }
}
