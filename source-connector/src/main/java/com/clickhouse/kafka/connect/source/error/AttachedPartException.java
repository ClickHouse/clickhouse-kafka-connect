package com.clickhouse.kafka.connect.source.error;

/**
 * Parts were attached on a server where attached rows keep the block numbers of their source table.
 */
public final class AttachedPartException extends SourceConnectorException {

    private static final long serialVersionUID = 1L;

    public AttachedPartException(String detail) {
        super(ReasonCode.ATTACH, detail, null);
    }

    public AttachedPartException(String detail, Throwable cause) {
        super(ReasonCode.ATTACH, detail, cause);
    }
}
