package com.clickhouse.kafka.connect.source.error;

/** Why a check failed, as support searches for it (hld-v4 §8.7). */
public enum ReasonCode {
    SETTINGS,
    IDENTITY,
    RANGE_CHECK,
    ATTACH,
    REUSE,
    PARTIAL_OFFSET,
    DROPPED,
    /** Logged and counted; never stops anything. */
    WARNING;

    public boolean isStop() {
        return this != WARNING;
    }
}
