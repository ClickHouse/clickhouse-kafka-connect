package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Cuts a huge new block into key slices of at most W rows (hld-v4 §8.3): the tiles of its fresh
 * part's marks over the closed set of that one block, edge units included, as one slice plan.
 */
final class KeySlicer {

    /** Fewer slices than this don't make a slice plan: the block is read whole. */
    static final int MIN_SLICES = 2;

    private final TilePlanner planner;

    /**
     * @param maxRowsPerTransaction W
     */
    KeySlicer(long maxRowsPerTransaction) {
        this.planner = new TilePlanner(maxRowsPerTransaction);
    }

    /**
     * The slice plan of {@code part}, or empty when it can't be cut into {@link #MIN_SLICES} or
     * more slices of one plan: no key to cut on, no marks (the part just went away), or more slices
     * than one plan holds.
     *
     * @param keyColumns the key prefix the table's tiles are cut on
     * @param marks the part's marks over {@code keyColumns}, in key order
     * @throws IllegalArgumentException if the part isn't a fresh part
     */
    Optional<Plan> slices(Part part, List<List<String>> keyColumns, List<Mark> marks) {
        if (!part.isFresh()) {
            throw new IllegalArgumentException(part.name() + " isn't a fresh part");
        }
        if (keyColumns.isEmpty() || marks.isEmpty()) {
            return Optional.empty();
        }
        List<Plan> plans =
                planner.plan(
                        part.partitionId(),
                        Plan.SNAPSHOT_SWEEP,
                        IntervalSet.of(part.minBlock()),
                        keyColumns,
                        marks,
                        Map.of(part.name(), part.hashOfAllFiles()));
        if (plans.size() != 1 || plans.get(0).units().size() < MIN_SLICES) {
            return Optional.empty();
        }
        return Optional.of(plans.get(0));
    }
}
