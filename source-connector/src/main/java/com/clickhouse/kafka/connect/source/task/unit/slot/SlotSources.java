package com.clickhouse.kafka.connect.source.task.unit.slot;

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
    final boolean fingerprints;
    final SliceSources slices;

    /**
     * @param closedSets the blocks every plan of a partition holds: the tiles own them
     * @param scanIntervalMs how often {@code system.parts} is read at most
     * @param maxRows W
     * @param fingerprints whether slots keep the fingerprints of the parts they read: only where a
     *     block number can be reused (plain MergeTree)
     * @param slices what a fresh part over W is cut into key slices from, and their offsets
     */
    public SlotSources(
            List<Integer> slots,
            Supplier<List<Part>> activeParts,
            Function<String, IntervalSet> closedSets,
            SlotBook book,
            LongSupplier clock,
            long scanIntervalMs,
            long maxRows,
            boolean fingerprints,
            SliceSources slices) {
        this.slices = slices;
        this.maxRows = maxRows;
        this.fingerprints = fingerprints;
        this.slots = List.copyOf(slots);
        this.activeParts = activeParts;
        this.closedSets = closedSets;
        this.book = book;
        this.clock = clock;
        this.scanIntervalMs = scanIntervalMs;
    }
}
