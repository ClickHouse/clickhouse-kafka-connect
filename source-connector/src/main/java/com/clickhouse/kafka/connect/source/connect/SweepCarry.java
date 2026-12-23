package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * The sweeps named by a sweep entry (several plans, or a catch-up round) not yet committed whole. A
 * plan's entry is named by its hash, so a plan with no committed unit can't be found in the
 * offsets; the first unit committed of such a sweep therefore carries every plan entry and the
 * sweep entry that names them. Only the task that holds all the sweep's plans carries it; the
 * others wait until they read it committed. After that, a task's later units commit as usual: a
 * task's transactions commit in order, so none of them is ever committed without its sweep's plans.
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

    /**
     * Whether a unit of {@code plan} may commit now: its sweep needs no sweep entry or is committed
     * whole, or this task carries it with the unit ({@link #toCarry}).
     */
    boolean mayCommit(Plan plan) {
        return isWhole(plan) || assignment.carriedSweep(plan).isPresent();
    }

    /**
     * Whether {@code plan}'s sweep still needs a unit to carry its entries: it is named by a sweep
     * entry, isn't committed whole, and no batch of this task carried it yet. Its tiles are then
     * read one at a time.
     */
    boolean awaitsCarrier(Plan plan) {
        return !isWhole(plan);
    }

    /** Every plan of {@code plan}'s sweep, when a unit of it must carry them; else none. */
    List<Plan> toCarry(Plan plan) {
        Optional<List<Plan>> sweep = assignment.carriedSweep(plan);
        return sweep.isEmpty() || isWhole(plan) ? List.of() : sweep.get();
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

    private boolean isWhole(Plan plan) {
        return !assignment.sweepOf(plan).namedByEntry()
                || carried.contains(id(plan))
                || view.sweepCommitted(plan.partition(), plan.sweep());
    }

    private static String id(Plan plan) {
        return plan.partition() + "/" + plan.sweep();
    }
}
