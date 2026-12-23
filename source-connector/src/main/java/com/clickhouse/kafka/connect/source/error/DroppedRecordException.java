package com.clickhouse.kafka.connect.source.error;

/** A transform or converter dropped a record, so the unit can't be committed whole. */
public final class DroppedRecordException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public DroppedRecordException(String detail) {
        super(ReasonCode.DROPPED, detail, null);
    }

    public DroppedRecordException(String detail, Throwable cause) {
        super(ReasonCode.DROPPED, detail, cause);
    }
}
