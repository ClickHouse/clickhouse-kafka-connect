package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** What a task's slot policies read from: its slots, the visible parts and the closed sets. */
public final class SlotSources {

    final List<Integer> slots;
    final Supplier<List<Part>> activeParts;
    final Function<String, IntervalSet> closedSets;
    final SlotBook book;
    final LongSupplier clock;
    final long scanIntervalMs;
    final long maxRows;

    /**
     * @param closedSets the blocks every plan of a partition holds: the tiles own them
     * @param scanIntervalMs how often {@code system.parts} is read at most
     * @param maxRows W
     */
    public SlotSources(
            List<Integer> slots,
            Supplier<List<Part>> activeParts,
            Function<String, IntervalSet> closedSets,
            SlotBook book,
            LongSupplier clock,
            long scanIntervalMs,
            long maxRows) {
        this.maxRows = maxRows;
        this.slots = List.copyOf(slots);
        this.activeParts = activeParts;
        this.closedSets = closedSets;
        this.book = book;
        this.clock = clock;
        this.scanIntervalMs = scanIntervalMs;
    }
}
