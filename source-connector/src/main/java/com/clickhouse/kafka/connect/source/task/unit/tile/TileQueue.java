package com.clickhouse.kafka.connect.source.task.unit.tile;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * A tile policy's pending tiles, in the order the connector assigned them, and those handed out to
 * be read. A sweep still waiting for the unit that carries its entries has one tile out at a time:
 * its first tile committed carries them, and its other tiles can't commit before.
 */
final class TileQueue {

    private final Map<WorkItem, UnitRef> units = new LinkedHashMap<>();
    private final Set<WorkItem> pending = new LinkedHashSet<>();
    private final Set<WorkItem> handedOut = new HashSet<>();
    private final Predicate<Plan> awaitsCarrier;

    /**
     * @param awaitsCarrier whether a plan's sweep still needs a unit to carry its entries
     */
    TileQueue(UnitKind kind, List<UnitRef> tiles, Predicate<Plan> awaitsCarrier) {
        this.awaitsCarrier = awaitsCarrier;
        for (UnitRef tile : tiles) {
            WorkItem item = new WorkItem(kind, tile.toString());
            units.put(item, tile);
            pending.add(item);
        }
    }

    Optional<WorkItem> next() {
        for (WorkItem item : pending) {
            if (handedOut.contains(item)) {
                continue;
            }
            Plan plan = units.get(item).plan();
            if (awaitsCarrier.test(plan) && sweepHandedOut(plan)) {
                continue;
            }
            handedOut.add(item);
            return Optional.of(item);
        }
        return Optional.empty();
    }

    private boolean sweepHandedOut(Plan plan) {
        for (WorkItem out : handedOut) {
            Plan other = units.get(out).plan();
            if (other.sweep() == plan.sweep() && other.partition().equals(plan.partition())) {
                return true;
            }
        }
        return false;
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
     * @throws IllegalStateException if the item isn't pending
     */
    void completed(WorkItem item) {
        requirePending(item);
        pending.remove(item);
        handedOut.remove(item);
    }

    /** Goes behind the tiles still pending. */
    void postpone(WorkItem item) {
        completed(item);
        pending.add(item);
    }

    void release(WorkItem item) {
        requirePending(item);
        handedOut.remove(item);
    }

    private void requirePending(WorkItem item) {
        if (!pending.contains(item)) {
            throw new IllegalStateException(item + " isn't a pending tile");
        }
    }
}
