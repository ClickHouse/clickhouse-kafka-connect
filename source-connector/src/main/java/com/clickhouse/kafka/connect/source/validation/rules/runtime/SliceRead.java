package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.Objects;

/** A key slice of a huge block about to be read: its frozen slice plan and the part it reads. */
public final class SliceRead {

    private final Plan slicePlan;
    private final long block;
    private final Part part;

    /**
     * @param part the part holding the block now, as the last scan of {@code system.parts} saw it
     */
    public SliceRead(Plan slicePlan, long block, Part part) {
        this.slicePlan = Objects.requireNonNull(slicePlan);
        this.block = block;
        this.part = Objects.requireNonNull(part);
    }

    Plan slicePlan() {
        return slicePlan;
    }

    long block() {
        return block;
    }

    Part part() {
        return part;
    }
}
