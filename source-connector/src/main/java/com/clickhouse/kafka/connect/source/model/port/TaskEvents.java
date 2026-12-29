package com.clickhouse.kafka.connect.source.model.port;

/**
 * What a running task reports for monitoring: the poll loop and the checks call it, the JMX metrics
 * implement it. Calls may come from several threads. An implementation never throws and never
 * blocks, so reporting can't fail or slow a read; every method defaults to doing nothing, so a new
 * event doesn't touch the callers that don't send it.
 */
public interface TaskEvents {

    /** Reports nothing: for tests and for code that runs before the metrics exist. */
    TaskEvents NONE = new TaskEvents() {};

    /**
     * A unit was read whole and its coverage proved.
     *
     * @param unitKind the unit's kind, as the {@code UnitKind} constant's name
     */
    default void unitRead(String unitKind, long rows) {}

    /** A transaction was handed to Connect: {@code rows} table rows in {@code records} records. */
    default void sent(long rows, long records) {}

    /** A check found a problem: a warning, a retry or the stop that fails the task. */
    default void violation(String ruleId) {}

    /** At start: the tiles this task's config holds, and how many are already committed. */
    default void tiles(long assigned, long done) {}

    /** One more tile committed. */
    default void tileDone() {}

    /**
     * After a scan of the parts: the blocks of this task's slots in {@code partition} still to be
     * delivered, and the lowest of them ({@code -1} when there are none).
     */
    default void backlog(String partition, long undeliveredBlocks, long oldestUndeliveredBlock) {}

    /** The task found its config stale: it sends nothing until the connector plans again. */
    default void stale(String why) {}
}
