package com.clickhouse.kafka.connect.source.model;

/** Reads units of work; the ClickHouse adapter implements it. */
public interface UnitSource {

    /**
     * Reads a unit whole, checking it as it streams in through a {@link ReadGuard}: every row
     * returned is in the unit's partition and in a required block, and comes back once. A result
     * with missing blocks is retried by the caller.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException to stop the task:
     *     a row breaks a range or identity rule, the stored plan doesn't match the table, or a
     *     column changed since the task started; never retried
     * @throws RuntimeException any other failure; retried only if it is temporary ({@code
     *     util.ReadRetries})
     */
    ReadResult read(ReadUnit unit);
}
