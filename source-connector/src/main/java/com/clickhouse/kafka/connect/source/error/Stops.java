package com.clickhouse.kafka.connect.source.error;

/** The one place a stop reason becomes its exception. */
public final class Stops {

    private Stops() {}

    public static SourceConnectorException of(ReasonCode reason, String detail) {
        switch (reason) {
            case SETTINGS:
                return new IneligibleTableException(detail);
            case IDENTITY:
                return new IdentityConflictException(detail);
            case RANGE_CHECK:
                return new IncompleteReadException(detail);
            case ATTACH:
                return new AttachedPartException(detail);
            case REUSE:
                return new ReusedBlockNumberException(detail);
            case PARTIAL_OFFSET:
                return new PartialCommitException(detail);
            case DROPPED:
                return new DroppedRecordException(detail);
            case PARTITION_DROP:
                return new DroppedPartitionException(detail);
            case WARNING:
                throw new IllegalArgumentException("a warning doesn't stop the task: " + detail);
            default:
                throw new IllegalStateException("no exception for reason " + reason);
        }
    }
}
