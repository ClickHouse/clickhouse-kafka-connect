package com.clickhouse.kafka.connect.source.connect.offsets;

import java.util.Objects;

/** A tile of a plan was delivered: which plan it belongs to and how many rows it sent. */
public final class UnitProgress {

    private final String planHash;
    private final long rows;

    private UnitProgress(String planHash, long rows) {
        if (rows < 0) {
            throw new IllegalArgumentException("negative row count " + rows);
        }
        this.planHash = Objects.requireNonNull(planHash);
        this.rows = rows;
    }

    public static UnitProgress done(String planHash, long rows) {
        return new UnitProgress(planHash, rows);
    }

    public String planHash() {
        return planHash;
    }

    public long rows() {
        return rows;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof UnitProgress
                && rows == ((UnitProgress) o).rows
                && planHash.equals(((UnitProgress) o).planHash);
    }

    @Override
    public int hashCode() {
        return Objects.hash(planHash, rows);
    }

    @Override
    public String toString() {
        return "done, " + rows + " rows of plan " + planHash;
    }
}
