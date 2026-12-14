package com.clickhouse.kafka.connect.source.guard;

/** Why the connector stopped instead of risking a lost or duplicated row. */
public enum StopReason {
    /** The table is missing, not eligible, or lost its eligibility. */
    SETTINGS,
    /** ATTACH or REPLACE PARTITION on a server where attached rows keep foreign identities. */
    ATTACH,
    /** A read's coverage stayed incomplete, or a row lay outside its part's block range. */
    RANGE_CHECK,
    /** A block number was reused after a lost part. */
    REUSE,
    /** The offsets contradict themselves, or a row identity is duplicated or claimed twice. */
    IDENTITY,
    /** A transaction was committed in the middle of a unit. */
    PARTIAL_OFFSET
}
