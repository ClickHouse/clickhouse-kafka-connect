package com.clickhouse.kafka.connect.source.task.unit;

/**
 * The kinds of data unit (hld-v4 §2), with the order {@code poll()} takes them in: a huge new
 * block's key slices come with the tiles (hld-v4 §6).
 */
public enum UnitKind {
    /** A key tile of the frozen plan, sweep 0. */
    SNAPSHOT_TILE(2, Coverage.MARKERS),
    /** A key tile of a backlog's frozen plan, sweep 1 to 63. */
    CATCH_UP_TILE(2, Coverage.MARKERS),
    /** A new block in its fresh part: the cheapest read, costlier once merged. */
    INCREMENTAL_FRESH(1, Coverage.OWN_PART),
    /** An undelivered block ClickHouse merged first, read from its holding part: the costliest. */
    INCREMENTAL_MERGED_AWAY(3, Coverage.OWN_PART),
    /** A key slice of a huge new block, read from the part holding the block. */
    KEY_SLICE(2, Coverage.OWN_PART);

    private final int priority;
    private final Coverage coverage;

    UnitKind(int priority, Coverage coverage) {
        this.priority = priority;
        this.coverage = coverage;
    }

    /** Lower goes first. */
    public int priority() {
        return priority;
    }

    public Coverage coverage() {
        return coverage;
    }
}
