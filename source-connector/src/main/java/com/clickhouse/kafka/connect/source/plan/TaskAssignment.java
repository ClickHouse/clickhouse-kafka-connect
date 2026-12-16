package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.List;

/**
 * One task's work: its units, largest first, the plans they belong to, and every plan of those
 * plans' sweeps, which the task checks against the committed offsets as a whole.
 */
public final class TaskAssignment {

    private final int taskId;
    private final List<UnitRef> units;
    private final List<Plan> plans;
    private final List<Plan> sweepPlans;
    private final List<Integer> slots;

    /**
     * @param sweepPlans every plan of each partition's sweep this task touches, with its own
     */
    public TaskAssignment(int taskId, List<UnitRef> units, List<Plan> sweepPlans) {
        this(taskId, units, sweepPlans, List.of());
    }

    /**
     * @param slots the slots whose new blocks this task reads, in every partition
     */
    public TaskAssignment(
            int taskId, List<UnitRef> units, List<Plan> sweepPlans, List<Integer> slots) {
        this.taskId = taskId;
        this.slots = List.copyOf(slots);
        this.units = List.copyOf(units);
        this.sweepPlans = List.copyOf(sweepPlans);
        List<Plan> plans = new ArrayList<>();
        for (UnitRef unit : units) {
            if (!plans.contains(unit.plan())) {
                plans.add(unit.plan());
            }
        }
        this.plans = List.copyOf(plans);
    }

    public int taskId() {
        return taskId;
    }

    public List<UnitRef> units() {
        return units;
    }

    public List<Integer> slots() {
        return slots;
    }

    /** Every plan of the sweeps of its units, its own included. */
    public List<Plan> sweepPlans() {
        return sweepPlans;
    }

    /** The plans of its units, in the order the units first name them. */
    public List<Plan> plans() {
        return plans;
    }

    @Override
    public String toString() {
        return "task " + taskId + " " + units;
    }
}
