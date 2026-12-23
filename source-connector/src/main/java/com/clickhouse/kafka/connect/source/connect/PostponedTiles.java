package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * The tiles a task read too early to commit: their sweep still waits for the unit that carries its
 * entries (R25). Reading one again helps only once that sweep is carried by this task or committed
 * by another, so until then the task's other units, of any priority, are picked before it. Whether
 * another task committed the sweep is read from the offsets at most once per {@code
 * poll.interval.ms} for each tile.
 */
final class PostponedTiles {

    private final SweepCarry sweeps;
    private final LongSupplier clock;
    private final long recheckMs;
    private final Map<WorkItem, Waiting> waiting = new HashMap<>();

    /**
     * @param recheckMs how long a tile waits before the offsets are read again for its sweep
     */
    PostponedTiles(SweepCarry sweeps, LongSupplier clock, long recheckMs) {
        this.sweeps = sweeps;
        this.clock = clock;
        this.recheckMs = recheckMs;
    }

    void add(WorkItem item, Plan plan) {
        waiting.put(item, new Waiting(plan, clock.getAsLong() + recheckMs));
    }

    void remove(WorkItem item) {
        waiting.remove(item);
    }

    boolean contains(WorkItem item) {
        return waiting.containsKey(item);
    }

    /**
     * Whether a postponed tile is worth reading again now: its sweep needs no carrier any more, or
     * the offsets, read once its wait is over, show the sweep committed. A tile not postponed is
     * always ready.
     */
    boolean ready(WorkItem item) {
        Waiting tile = waiting.get(item);
        if (tile == null || !sweeps.awaitsCarrier(tile.plan)) {
            return true;
        }
        long now = clock.getAsLong();
        if (now < tile.recheckAt) {
            return false;
        }
        if (sweeps.committedSince(tile.plan)) {
            return true;
        }
        waiting.put(item, new Waiting(tile.plan, now + recheckMs));
        return false;
    }

    private static final class Waiting {
        final Plan plan;
        final long recheckAt;

        Waiting(Plan plan, long recheckAt) {
            this.plan = plan;
            this.recheckAt = recheckAt;
        }
    }
}
