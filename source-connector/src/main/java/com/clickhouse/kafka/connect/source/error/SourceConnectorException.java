package com.clickhouse.kafka.connect.source.error;

import org.apache.kafka.connect.errors.ConnectException;

/**
 * The task can't go on without risking a lost or duplicated row, so it fails and an operator acts.
 * Never retried. The message starts with the reason code support searches for, e.g. {@code
 * [IDENTITY] slot 5 claimed block 7}.
 */
public abstract class SourceConnectorException extends ConnectException {

    private static final long serialVersionUID = 1L;

    private final ReasonCode reason;

    protected SourceConnectorException(ReasonCode reason, String detail, Throwable cause) {
        super("[" + reason + "] " + detail, cause);
        this.reason = reason;
    }

    public final String reasonCode() {
        return reason.name();
    }

    public final ReasonCode reason() {
        return reason;
    }
}
