package com.clickhouse.kafka.connect.source.error;

/**
 * The offsets contradict themselves or can't be read, or a row identity is duplicated or claimed
 * twice.
 */
public final class IdentityConflictException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public IdentityConflictException(String detail) {
        super(ReasonCode.IDENTITY, detail, null);
    }

    public IdentityConflictException(String detail, Throwable cause) {
        super(ReasonCode.IDENTITY, detail, cause);
    }
}
