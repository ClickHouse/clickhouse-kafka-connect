package com.clickhouse.kafka.connect.source.guard;

import org.apache.kafka.connect.errors.ConnectException;

/**
 * Fails the task with a reason code. The message format {@code STOP <REASON>: <detail>} is fixed,
 * so operators can search the logs for it.
 */
public final class StopException extends ConnectException {

    private static final long serialVersionUID = 1L;

    private final StopReason reason;

    public StopException(StopReason reason, String detail) {
        super("STOP " + reason + ": " + detail);
        this.reason = reason;
    }

    public StopException(StopReason reason, String detail, Throwable cause) {
        super("STOP " + reason + ": " + detail, cause);
        this.reason = reason;
    }

    public StopReason reason() {
        return reason;
    }
}
