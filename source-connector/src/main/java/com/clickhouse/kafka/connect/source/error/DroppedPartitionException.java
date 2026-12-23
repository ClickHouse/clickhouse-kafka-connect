package com.clickhouse.kafka.connect.source.error;

/**
 * Whole partitions left the table ({@code TRUNCATE}, {@code DROP PARTITION} and the like), so
 * committed progress points at rows that are gone; what to send then isn't designed yet.
 */
public final class DroppedPartitionException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public DroppedPartitionException(String detail) {
        super(ReasonCode.PARTITION_DROP, detail, null);
    }

    public DroppedPartitionException(String detail, Throwable cause) {
        super(ReasonCode.PARTITION_DROP, detail, cause);
    }
}
