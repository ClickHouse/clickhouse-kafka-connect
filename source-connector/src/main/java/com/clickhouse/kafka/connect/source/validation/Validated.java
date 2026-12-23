package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.port.ReadGuard;
import com.clickhouse.kafka.connect.source.model.port.TaskEvents;
import java.util.List;

/** The checks a port runs, so a caller can't read past them. */
public final class Validated {

    private Validated() {}

    /**
     * The checks a reader runs: each unit's plan values against the table's {@code sortKey} before
     * the query, then the result as it streams in.
     */
    public static ReadGuard reads(Validators validators, List<String> sortKey) {
        return reads(validators, sortKey, TaskEvents.NONE);
    }

    /** As {@link #reads(Validators, List)}, reporting each stop's rule id to {@code events}. */
    public static ReadGuard reads(Validators validators, List<String> sortKey, TaskEvents events) {
        return new ValidatedReads(validators, sortKey, Enforcer.running(events));
    }
}
