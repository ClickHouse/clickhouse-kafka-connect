package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** The tiles of the frozen snapshot plans, in the order the connector assigned them. */
final class SnapshotTilePolicy implements UnitPolicy {

    private final Map<WorkItem, UnitRef> units = new LinkedHashMap<>();
    private final Deque<WorkItem> pending = new ArrayDeque<>();

    SnapshotTilePolicy(List<UnitRef> pendingTiles) {
        for (UnitRef tile : pendingTiles) {
            WorkItem item = new WorkItem(UnitKind.SNAPSHOT_TILE, tile.toString());
            units.put(item, tile);
            pending.add(item);
        }
    }

    @Override
    public UnitKind kind() {
        return UnitKind.SNAPSHOT_TILE;
    }

    @Override
    public Optional<WorkItem> next() {
        return Optional.ofNullable(pending.peekFirst());
    }

    @Override
    public ReadUnit readUnit(WorkItem item) {
        UnitRef tile = tile(item);
        Plan plan = tile.plan();
        PlanUnit unit = tile.planUnit();
        List<String> keyColumns =
                plan.keyColumns().stream().map(c -> c.get(0)).collect(Collectors.toList());
        return ReadUnit.tile(
                plan.partition(),
                plan.closedSet(),
                keyColumns,
                unit.range(),
                unit.extraPredicate().orElse(null));
    }

    @Override
    public Commit commit(WorkItem item, ReadResult result) {
        UnitRef tile = tile(item);
        return Commit.tile(tile.plan(), tile.unit(), result.rows().size());
    }

    @Override
    public void completed(WorkItem item) {
        if (!item.equals(pending.peekFirst())) {
            throw new IllegalStateException(
                    item + " isn't the next tile; " + pending.peekFirst() + " is");
        }
        pending.removeFirst();
    }

    @Override
    public void postpone(WorkItem item) {
        completed(item);
        pending.addLast(item);
    }

    private UnitRef tile(WorkItem item) {
        UnitRef tile = units.get(item);
        if (tile == null) {
            throw new IllegalArgumentException(item + " isn't a tile of this task");
        }
        return tile;
    }
}
