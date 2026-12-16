package com.clickhouse.kafka.connect.source.model;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * What one slot of a partition has delivered: its blocks, kept as slot positions (see {@link
 * Slots}), and the fingerprints of the fresh parts it read. The delivered set only grows, and only
 * by blocks of this slot that are in no closed set: a closed-set block is a plan's to deliver.
 */
public final class SlotProgress {

    private final String partition;
    private final int slot;
    private final IntervalSet positions;
    private final Map<String, String> fingerprints;

    private SlotProgress(
            String partition, int slot, IntervalSet positions, Map<String, String> fingerprints) {
        this.partition = Objects.requireNonNull(partition);
        this.slot = slot;
        this.positions = Objects.requireNonNull(positions);
        this.fingerprints = fingerprints;
    }

    public static SlotProgress empty(String partition, int slot) {
        return new SlotProgress(partition, slot, IntervalSet.empty(), Map.of());
    }

    public static SlotProgress of(
            String partition, int slot, IntervalSet positions, Map<String, String> fingerprints) {
        return new SlotProgress(
                partition, slot, positions, Map.copyOf(new TreeMap<>(fingerprints)));
    }

    /**
     * This progress plus {@code block}, which the slot itself has read.
     *
     * @param closedSets the blocks of every plan of the partition
     * @throws IdentityConflictException if the block belongs to another slot or to a plan
     */
    public SlotProgress withBlock(long block, IntervalSet closedSets) {
        if (Slots.slotOf(block) != slot) {
            throw claim(block, "belongs to slot " + Slots.slotOf(block));
        }
        if (closedSets.contains(block)) {
            throw claim(block, "is in a closed set, so a tile delivers it");
        }
        long position = Slots.position(block);
        return positions.contains(position)
                ? this
                : new SlotProgress(partition, slot, positions.with(position), fingerprints);
    }

    /**
     * The delivered blocks that lie in {@code blocks}: only the overlap is put in block space, so a
     * long delivered history costs its ranges.
     */
    public IntervalSet deliveredWithin(IntervalSet blocks) {
        return Slots.toBlocks(slot, Slots.positionsWithin(slot, blocks).intersect(positions));
    }

    public boolean contains(long block) {
        return Slots.slotOf(block) == slot && positions.contains(Slots.position(block));
    }

    public String partition() {
        return partition;
    }

    public int slot() {
        return slot;
    }

    public IntervalSet positions() {
        return positions;
    }

    /** The blocks in block space; one range per block, so meant for small sets and tests. */
    public IntervalSet blocks() {
        return Slots.toBlocks(slot, positions);
    }

    public Map<String, String> fingerprints() {
        return fingerprints;
    }

    private IdentityConflictException claim(long block, String why) {
        return new IdentityConflictException(
                "slot "
                        + slot
                        + " of partition "
                        + partition
                        + " claimed block "
                        + block
                        + ", which "
                        + why);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof SlotProgress)) {
            return false;
        }
        SlotProgress other = (SlotProgress) o;
        return slot == other.slot
                && partition.equals(other.partition)
                && positions.equals(other.positions)
                && fingerprints.equals(other.fingerprints);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, slot, positions, fingerprints);
    }

    @Override
    public String toString() {
        return "slot " + slot + " of " + partition + ": " + positions;
    }
}
