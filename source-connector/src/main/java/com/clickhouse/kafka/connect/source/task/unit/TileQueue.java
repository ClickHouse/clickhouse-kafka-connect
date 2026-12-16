package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A tile policy's pending tiles, in the order the connector assigned them. */
final class TileQueue {

    private final Map<WorkItem, UnitRef> units = new LinkedHashMap<>();
    private final Deque<WorkItem> pending = new ArrayDeque<>();

    TileQueue(UnitKind kind, List<UnitRef> tiles) {
        for (UnitRef tile : tiles) {
            WorkItem item = new WorkItem(kind, tile.toString());
            units.put(item, tile);
            pending.add(item);
        }
    }

    Optional<WorkItem> next() {
        return Optional.ofNullable(pending.peekFirst());
    }

    /**
     * @throws IllegalArgumentException if the item isn't one of these tiles
     */
    UnitRef tile(WorkItem item) {
        UnitRef tile = units.get(item);
        if (tile == null) {
            throw new IllegalArgumentException(item + " isn't a tile of this task");
        }
        return tile;
    }

    /**
     * @throws IllegalStateException if the item isn't the next tile
     */
    void completed(WorkItem item) {
        if (!item.equals(pending.peekFirst())) {
            throw new IllegalStateException(
                    item + " isn't the next tile; " + pending.peekFirst() + " is");
        }
        pending.removeFirst();
    }

    void postpone(WorkItem item) {
        completed(item);
        pending.addLast(item);
    }
}
