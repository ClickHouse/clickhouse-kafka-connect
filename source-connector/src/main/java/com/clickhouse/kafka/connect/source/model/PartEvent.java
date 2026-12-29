package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/** One {@code system.part_log} event of the source table, on one replica. */
public final class PartEvent {

    /** The event types the running checks read; any other is {@link #OTHER}. */
    public enum Type {
        NEW_PART,
        MERGE_PARTS,
        MUTATE_PART,
        DOWNLOAD_PART,
        OTHER
    }

    private final String partName;
    private final Type type;
    private final long rows;
    private final long ageSeconds;

    public PartEvent(String partName, Type type, long rows) {
        this(partName, type, rows, 0);
    }

    /**
     * @param ageSeconds how long ago the event happened, by the server's clock
     */
    public PartEvent(String partName, Type type, long rows, long ageSeconds) {
        this.partName = Objects.requireNonNull(partName, "partName");
        this.type = Objects.requireNonNull(type, "type");
        this.rows = rows;
        this.ageSeconds = ageSeconds;
    }

    public long ageSeconds() {
        return ageSeconds;
    }

    public String partName() {
        return partName;
    }

    public Type type() {
        return type;
    }

    public long rows() {
        return rows;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PartEvent)) {
            return false;
        }
        PartEvent other = (PartEvent) o;
        return partName.equals(other.partName) && type == other.type && rows == other.rows;
    }

    @Override
    public int hashCode() {
        return Objects.hash(partName, type, rows);
    }

    @Override
    public String toString() {
        return type + " " + partName + " (" + rows + " rows)";
    }
}
