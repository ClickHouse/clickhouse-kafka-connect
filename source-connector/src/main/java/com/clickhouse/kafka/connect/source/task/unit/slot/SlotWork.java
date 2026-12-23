package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import java.util.Objects;

/** Blocks of one slot to read from one part: a fresh part's block, or merged-away blocks. */
final class SlotWork {

    private final Part part;
    private final int slot;
    private final IntervalSet blocks;

    SlotWork(Part part, int slot, IntervalSet blocks) {
        this.part = Objects.requireNonNull(part);
        this.slot = slot;
        this.blocks = Objects.requireNonNull(blocks);
    }

    Part partSource() {
        return part;
    }

    String partition() {
        return part.partitionId();
    }

    String part() {
        return part.name();
    }

    /** The part as inserted, one block, read by its name; otherwise a merge holds the blocks. */
    boolean fresh() {
        return part.isFresh();
    }

    long partRows() {
        return part.rows();
    }

    int slot() {
        return slot;
    }

    IntervalSet blocks() {
        return blocks;
    }

    @Override
    public String toString() {
        return (fresh() ? "fresh " : "merged-away ")
                + blocks
                + " of slot "
                + slot
                + " in "
                + part();
    }
}
