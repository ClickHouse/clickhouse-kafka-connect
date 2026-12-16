package com.clickhouse.kafka.connect.source.model;

/**
 * Slot arithmetic for new blocks. Blocks are dealt to {@link #COUNT} slots round-robin, and the
 * order shifts by one every 16 blocks, so a repeating insert pattern doesn't keep landing on one
 * slot: {@code slot(b) = (b + b / 16) % 16}.
 *
 * <p>Each slot owns exactly one block in every aligned group of 16 ({@code 16q … 16q + 15}), so a
 * slot's blocks are numbered by their group {@code q = b / 16}. Delivered sets are stored over
 * these positions, where a slot's consecutive blocks form one range.
 */
public final class Slots {

    public static final int COUNT = 16;

    private Slots() {}

    public static int slotOf(long block) {
        if (block < 0) {
            throw new IllegalArgumentException("negative block " + block);
        }
        // (b + b / 16) % 16, without overflowing near Long.MAX_VALUE
        return (int) ((block % COUNT + (block / COUNT) % COUNT) % COUNT);
    }

    public static long position(long block) {
        if (block < 0) {
            throw new IllegalArgumentException("negative block " + block);
        }
        return block / COUNT;
    }

    public static long blockAt(int slot, long position) {
        if (slot < 0 || slot >= COUNT || position < 0 || position > Long.MAX_VALUE / COUNT) {
            throw new IllegalArgumentException("slot " + slot + ", position " + position);
        }
        return COUNT * position + Math.floorMod(slot - position, COUNT);
    }

    public static int taskOf(int slot, int tasks) {
        if (slot < 0 || slot >= COUNT || tasks < 1) {
            throw new IllegalArgumentException("slot " + slot + " of " + tasks + " tasks");
        }
        return slot % tasks;
    }

    /** The positions of a slot's blocks; every block must belong to the slot. */
    public static IntervalSet toPositions(int slot, IntervalSet blocks) {
        // a slot never owns two adjacent blocks, so each of its blocks is a range of its own
        if (blocks.count() != blocks.rangeCount()) {
            throw new IllegalArgumentException("adjacent blocks can't all be in slot " + slot);
        }
        long[] positions = new long[blocks.rangeCount()];
        int i = 0;
        for (long[] range : blocks.ranges()) {
            if (slotOf(range[0]) != slot) {
                throw new IllegalArgumentException("block " + range[0] + " isn't in slot " + slot);
            }
            positions[i++] = position(range[0]);
        }
        return IntervalSet.of(positions);
    }

    /**
     * The positions of the slot's blocks that lie in {@code blocks}, whichever slots the blocks
     * belong to. A range of blocks becomes one range of positions, so a large merged part costs its
     * ranges, not its blocks.
     */
    public static IntervalSet positionsWithin(int slot, IntervalSet blocks) {
        // the ranges ascend, and so do their positions: built in one pass
        IntervalSet.Builder positions = IntervalSet.builder();
        for (long[] range : blocks.ranges()) {
            long first = position(range[0]);
            long last = position(range[1]);
            // each position holds one block of the slot, increasing; only the ends can fall out
            if (blockAt(slot, first) < range[0]) {
                first++;
            }
            if (blockAt(slot, last) > range[1]) {
                last--;
            }
            if (first <= last) {
                positions.add(first, last);
            }
        }
        return positions.build();
    }

    /** The blocks at these positions. One range per block, so meant for small sets. */
    public static IntervalSet toBlocks(int slot, IntervalSet positions) {
        long[] blocks = new long[Math.toIntExact(positions.count())];
        int i = 0;
        for (long[] range : positions.ranges()) {
            for (long q = range[0]; q <= range[1]; q++) {
                blocks[i++] = blockAt(slot, q);
            }
        }
        return IntervalSet.of(blocks);
    }
}
