package com.clickhouse.kafka.connect.source.model;

/** Reads units of work; the ClickHouse adapter implements it. */
public interface UnitSource {

    /**
     * Reads a unit whole. A result with missing blocks is retried by the caller; a row that breaks
     * an identity rule throws.
     */
    ReadResult read(ReadUnit unit);
}
