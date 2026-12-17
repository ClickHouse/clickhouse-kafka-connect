package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import java.util.Objects;

/**
 * What a complete read commits: a tile of its frozen plan, with its rows; a slot's progress with
 * the unit's blocks added; or a key slice of a huge block, with its slot's progress after it.
 */
public final class Commit {

    /** Which entry the unit's records carry. */
    public enum Kind {
        TILE,
        SLOT,
        SLICE
    }

    private final Kind kind;
    private final Plan plan;
    private final int unit;
    private final long rows;
    private final SlotProgress slot;
    private final long block;
    private final boolean opensSlices;
    private final boolean lastSlice;

    private Commit(
            Kind kind,
            Plan plan,
            int unit,
            long rows,
            SlotProgress slot,
            long block,
            boolean opensSlices,
            boolean lastSlice) {
        this.kind = kind;
        this.plan = plan;
        this.unit = unit;
        this.rows = rows;
        this.slot = slot;
        this.block = block;
        this.opensSlices = opensSlices;
        this.lastSlice = lastSlice;
    }

    public static Commit tile(Plan plan, int unit, long rows) {
        return new Commit(
                Kind.TILE, Objects.requireNonNull(plan), unit, rows, null, 0, false, false);
    }

    public static Commit slot(SlotProgress progress) {
        return new Commit(Kind.SLOT, null, 0, 0, Objects.requireNonNull(progress), 0, false, false);
    }

    /**
     * Slice {@code slice} of the slice plan of {@code block}.
     *
     * @param progress the slot's progress once the slice is delivered: with the block being sliced,
     *     or, after the last slice, with the block delivered
     * @param opensSlices whether this slice is the first committed, so its records also carry the
     *     slot entry that names the block as being sliced
     * @param lastSlice whether every other slice is done, so its records carry the slot entry with
     *     the block delivered instead of the slice's
     */
    public static Commit slice(
            Plan slicePlan,
            long block,
            int slice,
            long rows,
            SlotProgress progress,
            boolean opensSlices,
            boolean lastSlice) {
        if (opensSlices && lastSlice) {
            throw new IllegalArgumentException("the last slice delivers its block, it opens none");
        }
        return new Commit(
                Kind.SLICE,
                Objects.requireNonNull(slicePlan),
                slice,
                rows,
                Objects.requireNonNull(progress),
                block,
                opensSlices,
                lastSlice);
    }

    public Kind kind() {
        return kind;
    }

    public Plan plan() {
        return require(Kind.TILE, plan);
    }

    public int unit() {
        require(Kind.TILE, plan);
        return unit;
    }

    /** The rows a tile or a slice delivered. */
    public long rows() {
        if (kind == Kind.SLOT) {
            throw new IllegalStateException("a SLOT commit has no row count");
        }
        return rows;
    }

    /** The slot's progress once the unit is delivered. */
    public SlotProgress slotProgress() {
        if (kind == Kind.TILE) {
            throw new IllegalStateException("a TILE commit has no slot progress");
        }
        return slot;
    }

    public Plan slicePlan() {
        return require(Kind.SLICE, plan);
    }

    public long block() {
        require(Kind.SLICE, plan);
        return block;
    }

    public int slice() {
        require(Kind.SLICE, plan);
        return unit;
    }

    public boolean opensSlices() {
        require(Kind.SLICE, plan);
        return opensSlices;
    }

    public boolean lastSlice() {
        require(Kind.SLICE, plan);
        return lastSlice;
    }

    private <T> T require(Kind wanted, T value) {
        if (kind != wanted) {
            throw new IllegalStateException("a " + kind + " commit has no " + wanted + " fields");
        }
        return value;
    }
}
