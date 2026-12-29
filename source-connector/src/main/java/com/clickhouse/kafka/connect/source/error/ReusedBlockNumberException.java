package com.clickhouse.kafka.connect.source.error;

/** A block number was given to a new insert after its part was lost. */
public final class ReusedBlockNumberException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public ReusedBlockNumberException(String detail) {
        super(ReasonCode.REUSE, detail, null);
    }

    public ReusedBlockNumberException(String detail, Throwable cause) {
        super(ReasonCode.REUSE, detail, cause);
    }
}
