package com.clickhouse.kafka.connect.source.validation.rules.plan;

import com.clickhouse.kafka.connect.source.model.Plan;

/** A plan about to be frozen in the task configs, with what it's checked against. */
public final class PlannedPlan {

    private final Plan plan;
    private final long maxRows;
    private final long entryBytes;
    private final long maxEntryBytes;

    /**
     * @param maxRows W
     * @param entryBytes the size of its offset entry as Connect will write it
     * @param maxEntryBytes the offset value cap
     */
    public PlannedPlan(Plan plan, long maxRows, long entryBytes, long maxEntryBytes) {
        this.plan = plan;
        this.maxRows = maxRows;
        this.entryBytes = entryBytes;
        this.maxEntryBytes = maxEntryBytes;
    }

    Plan plan() {
        return plan;
    }

    long maxRows() {
        return maxRows;
    }

    long entryBytes() {
        return entryBytes;
    }

    long maxEntryBytes() {
        return maxEntryBytes;
    }
}
