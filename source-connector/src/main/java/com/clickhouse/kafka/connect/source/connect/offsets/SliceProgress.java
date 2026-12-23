package com.clickhouse.kafka.connect.source.connect.offsets;

import java.util.Objects;

/** A key slice of a block too large for one unit was delivered. */
public final class SliceProgress {

    private final String slicePlanHash;
    private final long rows;

    private SliceProgress(String slicePlanHash, long rows) {
        if (rows < 0) {
            throw new IllegalArgumentException("negative row count " + rows);
        }
        this.slicePlanHash = Objects.requireNonNull(slicePlanHash);
        this.rows = rows;
    }

    public static SliceProgress done(String slicePlanHash, long rows) {
        return new SliceProgress(slicePlanHash, rows);
    }

    public String slicePlanHash() {
        return slicePlanHash;
    }

    public long rows() {
        return rows;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SliceProgress
                && rows == ((SliceProgress) o).rows
                && slicePlanHash.equals(((SliceProgress) o).slicePlanHash);
    }

    @Override
    public int hashCode() {
        return Objects.hash(slicePlanHash, rows);
    }

    @Override
    public String toString() {
        return "slice done, " + rows + " rows of slice plan " + slicePlanHash;
    }
}
