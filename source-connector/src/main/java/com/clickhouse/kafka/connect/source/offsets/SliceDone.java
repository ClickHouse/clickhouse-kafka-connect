package com.clickhouse.kafka.connect.source.offsets;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** The value of a delivered key slice of a block too large for one unit. */
public final class SliceDone {

    private static final Set<String> FIELDS = Set.of("sh", "rows");

    private final String slicePlanHash;
    private final long rows;

    private SliceDone(String slicePlanHash, long rows) {
        this.slicePlanHash = slicePlanHash;
        this.rows = rows;
    }

    public static SliceDone of(String slicePlanHash, long rows) {
        return new SliceDone(slicePlanHash, rows);
    }

    public static SliceDone from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        OffsetValues.status(key, value, OffsetValues.DONE);
        return of(OffsetValues.string(key, value, "sh"), OffsetValues.number(key, value, "rows"));
    }

    public String slicePlanHash() {
        return slicePlanHash;
    }

    public long rows() {
        return rows;
    }

    public Map<String, Object> toOffset() {
        Map<String, Object> value = OffsetValues.value(OffsetValues.DONE);
        value.put("sh", slicePlanHash);
        value.put("rows", rows);
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof SliceDone)) {
            return false;
        }
        SliceDone other = (SliceDone) o;
        return rows == other.rows && slicePlanHash.equals(other.slicePlanHash);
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
