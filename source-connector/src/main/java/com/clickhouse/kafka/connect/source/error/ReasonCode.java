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
    /** {@code TRUNCATE} or {@code DROP PARTITION}: the handling isn't designed yet (§8.16). */
    PARTITION_DROP,
    /** Logged and counted; never stops anything. */
    WARNING;

    public boolean isStop() {
        return this != WARNING;
    }
}
