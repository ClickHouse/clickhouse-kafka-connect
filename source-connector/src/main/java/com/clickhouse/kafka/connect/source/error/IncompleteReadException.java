package com.clickhouse.kafka.connect.source.error;

/** A read's coverage stayed incomplete, or a row lay outside its part's block range. */
public final class IncompleteReadException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public IncompleteReadException(String detail) {
        super(ReasonCode.RANGE_CHECK, detail, null);
    }

    public IncompleteReadException(String detail, Throwable cause) {
        super(ReasonCode.RANGE_CHECK, detail, cause);
    }
}
