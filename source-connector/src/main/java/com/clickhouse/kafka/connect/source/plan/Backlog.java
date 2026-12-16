package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * A partition's catch-up backlog: the blocks its slots own and haven't delivered (in no closed set,
 * not in the start set), in the parts that are mostly such blocks. A part mostly delivered would be
 * read whole by a round's tiles for a few blocks, so its blocks stay with the slots' merged-away
 * reads (hld-v4 §8.3 "Not proposed"). Counted from {@code system.parts} and the slots' delivered
 * sets in slot space, without listing the blocks; a merged part's holes count as blocks, and its
 * rows are shared out by its blocks.
 */
public final class Backlog {

    /** A part joins the backlog when at least this share of its block range is undelivered. */
    static final double MIN_UNDELIVERED_SHARE = 0.5;

    private final String partition;
    private final List<PartBacklog> parts;

    private Backlog(String partition, List<PartBacklog> parts) {
        this.partition = partition;
        this.parts = List.copyOf(parts);
    }

    /**
     * The backlogs of every partition of {@code activeParts}, by partition id.
     *
     * @param owned the blocks of a partition the slots don't own: every closed set, and the start
     *     set in {@code incremental} mode
     * @param delivered every slot's committed progress in a partition
     */
    public static Map<String, Backlog> of(
            List<Part> activeParts,
            Function<String, IntervalSet> owned,
            Function<String, List<SlotProgress>> delivered) {
        Map<String, List<Part>> byPartition = new TreeMap<>();
        for (Part part : activeParts) {
            byPartition.computeIfAbsent(part.partitionId(), p -> new ArrayList<>()).add(part);
        }
        Map<String, Backlog> backlogs = new TreeMap<>();
        byPartition.forEach(
                (partition, parts) ->
                        backlogs.put(
                                partition,
                                of(
                                        partition,
                                        parts,
                                        owned.apply(partition),
                                        delivered.apply(partition))));
        return backlogs;
    }

    static Backlog of(
            String partition, List<Part> parts, IntervalSet owned, List<SlotProgress> delivered) {
        List<IntervalSet> ownedPositions = new ArrayList<>(Slots.COUNT);
        List<IntervalSet> deliveredPositions = new ArrayList<>(Slots.COUNT);
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            ownedPositions.add(Slots.positionsWithin(slot, owned));
            deliveredPositions.add(IntervalSet.empty());
        }
        for (SlotProgress progress : delivered) {
            deliveredPositions.set(progress.slot(), progress.positions());
        }
        List<PartBacklog> backlog = new ArrayList<>();
        List<Part> sorted = new ArrayList<>(parts);
        sorted.sort(Comparator.comparingLong(Part::minBlock));
        for (Part part : sorted) {
            IntervalSet range = IntervalSet.range(part.minBlock(), part.maxBlock());
            List<IntervalSet> pending = new ArrayList<>(Slots.COUNT);
            long blocks = 0;
            for (int slot = 0; slot < Slots.COUNT; slot++) {
                IntervalSet left =
                        Slots.positionsWithin(slot, range)
                                .minus(ownedPositions.get(slot))
                                .minus(deliveredPositions.get(slot));
                pending.add(left);
                blocks += left.count();
            }
            double share = (double) blocks / range.count();
            if (blocks > 0 && share >= MIN_UNDELIVERED_SHARE) {
                backlog.add(
                        new PartBacklog(part, pending, blocks, Math.round(part.rows() * share)));
            }
        }
        return new Backlog(partition, backlog);
    }

    public String partition() {
        return partition;
    }

    /** The parts in the backlog, by first block. */
    List<PartBacklog> parts() {
        return parts;
    }

    /** Undelivered slot-owned blocks of the backlog's parts. */
    public long blocks() {
        return parts.stream().mapToLong(p -> p.blocks).sum();
    }

    /** The rows of those blocks, estimated. */
    public long rows() {
        return parts.stream().mapToLong(p -> p.rows).sum();
    }

    @Override
    public String toString() {
        return blocks() + " blocks and about " + rows() + " rows in " + parts.size() + " parts";
    }

    /** One part of the backlog: its undelivered slot-owned blocks, by slot, in slot space. */
    static final class PartBacklog {
        final Part part;
        final long blocks;
        final long rows;
        private final List<IntervalSet> positions;

        PartBacklog(Part part, List<IntervalSet> positions, long blocks, long rows) {
            this.part = part;
            this.positions = List.copyOf(positions);
            this.blocks = blocks;
            this.rows = rows;
        }

        /** The blocks themselves; one range per block, so for parts a round takes only. */
        IntervalSet blockSet() {
            IntervalSet blocks = IntervalSet.empty();
            for (int slot = 0; slot < Slots.COUNT; slot++) {
                blocks = blocks.union(Slots.toBlocks(slot, positions.get(slot)));
            }
            return blocks;
        }
    }
}
