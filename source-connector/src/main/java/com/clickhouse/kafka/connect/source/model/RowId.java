package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/**
 * The identity of one ClickHouse row: its partition, {@code _block_number} and {@code
 * _block_offset}, written {@code partition:block:offset}.
 */
public final class RowId {

    private final String partition;
    private final long block;
    private final long offset;

    private RowId(String partition, long block, long offset) {
        if (partition.isEmpty() || block < 0 || offset < 0) {
            throw new IllegalArgumentException(
                    "invalid row id " + partition + ":" + block + ":" + offset);
        }
        this.partition = partition;
        this.block = block;
        this.offset = offset;
    }

    public static RowId of(String partition, long block, long offset) {
        return new RowId(partition, block, offset);
    }

    public static RowId parse(String text) {
        int second = text.lastIndexOf(':');
        int first = second > 0 ? text.lastIndexOf(':', second - 1) : -1;
        if (first <= 0) {
            throw new IllegalArgumentException("not a row id: \"" + text + "\"");
        }
        try {
            return new RowId(
                    text.substring(0, first),
                    Long.parseLong(text.substring(first + 1, second)),
                    Long.parseLong(text.substring(second + 1)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a row id: \"" + text + "\"", e);
        }
    }

    public String partition() {
        return partition;
    }

    public long block() {
        return block;
    }

    public long offset() {
        return offset;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RowId)) {
            return false;
        }
        RowId other = (RowId) o;
        return block == other.block && offset == other.offset && partition.equals(other.partition);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, block, offset);
    }

    @Override
    public String toString() {
        return partition + ":" + block + ":" + offset;
    }
}
