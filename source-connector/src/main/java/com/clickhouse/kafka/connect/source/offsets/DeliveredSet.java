package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.guard.StopException;
import com.clickhouse.kafka.connect.source.guard.StopReason;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.Map;
import java.util.Objects;

/**
 * The blocks one slot of a partition has delivered, kept as slot positions. It only grows, and only
 * by blocks that belong to this slot and to no closed set: a closed-set block is delivered by the
 * plan's tiles, never by a slot.
 */
public final class DeliveredSet {

    private final String partition;
    private final int slot;
    private final IntervalSet positions;

    private DeliveredSet(String partition, int slot, IntervalSet positions) {
        this.partition = partition;
        this.slot = slot;
        this.positions = positions;
    }

    public static DeliveredSet empty(String partition, int slot) {
        return new DeliveredSet(partition, slot, IntervalSet.empty());
    }

    public static DeliveredSet of(String partition, int slot, SlotState state) {
        return new DeliveredSet(partition, slot, state.deliveredPositions());
    }

    /**
     * This set plus {@code block}, which the slot itself has read.
     *
     * @param closedSets the blocks of every plan of the partition
     * @throws StopException {@code IDENTITY} if the block belongs to another slot or to a plan
     */
    public DeliveredSet withBlock(long block, IntervalSet closedSets) {
        if (Slots.slotOf(block) != slot) {
            throw claim(block, "belongs to slot " + Slots.slotOf(block));
        }
        if (closedSets.contains(block)) {
            throw claim(block, "is in a closed set, so a tile delivers it");
        }
        long position = Slots.position(block);
        return positions.contains(position)
                ? this
                : new DeliveredSet(partition, slot, positions.with(position));
    }

    public boolean contains(long block) {
        return Slots.slotOf(block) == slot && positions.contains(Slots.position(block));
    }

    /** The blocks in block space; one range per block, so meant for small sets and tests. */
    public IntervalSet blocks() {
        return Slots.toBlocks(slot, positions);
    }

    public String partition() {
        return partition;
    }

    public int slot() {
        return slot;
    }

    public SlotState toState(Map<String, String> fingerprints) {
        return SlotState.of(positions, fingerprints);
    }

    private StopException claim(long block, String why) {
        return new StopException(
                StopReason.IDENTITY,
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
        if (!(o instanceof DeliveredSet)) {
            return false;
        }
        DeliveredSet other = (DeliveredSet) o;
        return slot == other.slot
                && partition.equals(other.partition)
                && positions.equals(other.positions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, slot, positions);
    }

    @Override
    public String toString() {
        return "slot " + slot + " of " + partition + ": " + positions;
    }
}
