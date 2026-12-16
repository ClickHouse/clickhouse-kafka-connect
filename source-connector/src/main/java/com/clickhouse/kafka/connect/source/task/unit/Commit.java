package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.Objects;

/** What a complete read of a tile commits: the tile, of its frozen plan, with its rows. */
public final class Commit {

    private final Plan plan;
    private final int unit;
    private final long rows;

    public Commit(Plan plan, int unit, long rows) {
        this.plan = Objects.requireNonNull(plan);
        this.unit = unit;
        this.rows = rows;
    }

    public Plan plan() {
        return plan;
    }

    public int unit() {
        return unit;
    }

    public long rows() {
        return rows;
    }
}
