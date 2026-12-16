package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * The sweeps of several plans this task must still carry whole. A plan's entry is named by its
 * hash, so a plan with no committed unit can't be found in the offsets; the first unit a task
 * commits of such a sweep therefore carries every plan entry and the sweep entry that names them.
 * After that, or once the task reads them committed, its later units commit as usual: a task's
 * transactions commit in order, so none of them is ever committed without its sweep's plans.
 */
final class SweepCarry {

    private final String table;
    private final TaskAssignment assignment;
    private final OffsetsView view;
    private final OffsetStorageReader offsets;
    private final Set<String> carried = new HashSet<>();

    SweepCarry(
            String table,
            TaskAssignment assignment,
            OffsetsView view,
            OffsetStorageReader offsets) {
        this.table = table;
        this.assignment = assignment;
        this.view = view;
        this.offsets = offsets;
    }

    /** Every plan of {@code plan}'s sweep, when a unit of it must carry them; else none. */
    List<Plan> toCarry(Plan plan) {
        List<Plan> sweep = assignment.sweepOf(plan);
        boolean whole =
                sweep.size() == 1
                        || carried.contains(id(plan))
                        || view.sweepCommitted(plan.partition(), plan.sweep());
        return whole ? List.of() : sweep;
    }

    /**
     * Reads the offsets again: another task may have committed the sweep whole since this one
     * started.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an entry is
     *     unreadable
     */
    boolean committedSince(Plan plan) {
        if (OffsetStore.sweepCommitted(offsets, table, assignment.sweepOf(plan))) {
            carried.add(id(plan));
            return true;
        }
        return false;
    }

    /** A batch that carried the sweep was handed to Connect. */
    void carried(Plan plan) {
        carried.add(id(plan));
    }

    private static String id(Plan plan) {
        return plan.partition() + "/" + plan.sweep();
    }
}
