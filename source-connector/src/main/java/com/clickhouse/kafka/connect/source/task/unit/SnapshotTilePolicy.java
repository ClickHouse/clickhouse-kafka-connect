package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/** The tiles of the frozen snapshot plans, in the order the connector assigned them. */
final class SnapshotTilePolicy implements UnitPolicy {

    private final TileQueue tiles;

    SnapshotTilePolicy(List<UnitRef> pendingTiles) {
        this.tiles = new TileQueue(UnitKind.SNAPSHOT_TILE, pendingTiles);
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
                keyColumns(plan),
                unit.range(),
                unit.extraPredicate().orElse(null));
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

    /** The plan's key expressions, as its key ranges compare them. */
    static List<String> keyColumns(Plan plan) {
        return plan.keyColumns().stream().map(c -> c.get(0)).collect(Collectors.toList());
    }
}
