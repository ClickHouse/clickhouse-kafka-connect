package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import java.util.Objects;

/**
 * What a complete read commits: a tile of its frozen plan, with its rows; or a slot's progress with
 * the unit's blocks added.
 */
public final class Commit {

    /** Which entry the unit's records carry. */
    public enum Kind {
        TILE,
        SLOT
    }

    private final Kind kind;
    private final Plan plan;
    private final int unit;
    private final long rows;
    private final SlotProgress slot;

    private Commit(Kind kind, Plan plan, int unit, long rows, SlotProgress slot) {
        this.kind = kind;
        this.plan = plan;
        this.unit = unit;
        this.rows = rows;
        this.slot = slot;
    }

    public static Commit tile(Plan plan, int unit, long rows) {
        return new Commit(Kind.TILE, Objects.requireNonNull(plan), unit, rows, null);
    }

    public static Commit slot(SlotProgress progress) {
        return new Commit(Kind.SLOT, null, 0, 0, Objects.requireNonNull(progress));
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

    public long rows() {
        require(Kind.TILE, plan);
        return rows;
    }

    /** The slot's progress once the unit is delivered. */
    public SlotProgress slotProgress() {
        return require(Kind.SLOT, slot);
    }

    private <T> T require(Kind wanted, T value) {
        if (kind != wanted) {
            throw new IllegalStateException("a " + kind + " commit has no " + wanted + " fields");
        }
        return value;
    }
}
