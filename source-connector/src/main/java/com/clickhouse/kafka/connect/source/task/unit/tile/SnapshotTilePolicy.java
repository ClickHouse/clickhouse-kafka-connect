package com.clickhouse.kafka.connect.source.task.unit.tile;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

/** The tiles of the frozen snapshot plans, in the order the connector assigned them. */
final class SnapshotTilePolicy implements UnitPolicy {

    private final TileQueue tiles;

    /**
     * @param awaitsCarrier whether a plan's sweep still needs a unit to carry its entries
     */
    SnapshotTilePolicy(List<UnitRef> pendingTiles, Predicate<Plan> awaitsCarrier) {
        this.tiles = new TileQueue(UnitKind.SNAPSHOT_TILE, pendingTiles, awaitsCarrier);
    }

    @Override
    public UnitKind kind() {
        return UnitKind.SNAPSHOT_TILE;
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
        return ReadUnit.tile(
                plan.partition(),
                plan.closedSet(),
                Plan.keyColumns(plan),
                unit.range(),
                unit.extraPredicate().orElse(null));
    }

    @Override
    public Commit commit(WorkItem item, int rows) {
        UnitRef tile = tiles.tile(item);
        return Commit.tile(tile.plan(), tile.unit(), rows);
    }

    @Override
    public long expectedRows(WorkItem item) {
        return tiles.tile(item).estimatedRows();
    }

    @Override
    public void completed(WorkItem item) {
        tiles.completed(item);
    }

    @Override
    public void postpone(WorkItem item) {
        tiles.postpone(item);
    }

    @Override
    public void release(WorkItem item) {
        tiles.release(item);
    }
}
