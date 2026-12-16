package com.clickhouse.kafka.connect.source.error;

/** A transaction was committed in the middle of a unit. */
public final class PartialCommitException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public PartialCommitException(String detail) {
        super(ReasonCode.PARTIAL_OFFSET, detail, null);
    }

    public PartialCommitException(String detail, Throwable cause) {
        super(ReasonCode.PARTIAL_OFFSET, detail, cause);
    }
}
