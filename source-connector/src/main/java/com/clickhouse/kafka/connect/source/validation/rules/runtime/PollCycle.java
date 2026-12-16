package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.Objects;

/**
 * What one task sees of the table in one cycle of the running checks, read together: the table's
 * eligibility now, and what the task knew of it at start.
 */
public final class PollCycle {

    private final TableSnapshot table;
    private final String uuidAtStart;

    private PollCycle(TableSnapshot table, String uuidAtStart) {
        this.table = Objects.requireNonNull(table, "table");
        this.uuidAtStart = Objects.requireNonNull(uuidAtStart, "uuidAtStart");
    }

    /**
     * @param table the table as {@link
     *     com.clickhouse.kafka.connect.source.model.MetadataSource#eligibility()} reads it now
     * @param uuidAtStart the table's UUID when the task started
     */
    public static PollCycle of(TableSnapshot table, String uuidAtStart) {
        return new PollCycle(table, uuidAtStart);
    }

    public TableSnapshot table() {
        return table;
    }

    public String uuidAtStart() {
        return uuidAtStart;
    }
}
