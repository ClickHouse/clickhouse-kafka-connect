package com.clickhouse.kafka.connect.source.error;

/** The table is missing, isn't eligible, or lost its eligibility. */
public final class IneligibleTableException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public IneligibleTableException(String detail) {
        super(ReasonCode.SETTINGS, detail, null);
    }

    public IneligibleTableException(String detail, Throwable cause) {
        super(ReasonCode.SETTINGS, detail, cause);
    }
}
