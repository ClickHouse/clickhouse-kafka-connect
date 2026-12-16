package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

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
    private final Map<String, IntervalSet> closedSets;

    /**
     * @param sweepPlans every plan of each partition's sweep this task touches, with its own
     */
    public TaskAssignment(int taskId, List<UnitRef> units, List<Plan> sweepPlans) {
        this(taskId, units, sweepPlans, List.of());
    }

    /**
     * @param slots the slots whose new blocks this task reads, in every partition; they don't claim
     *     the blocks of {@code sweepPlans}' closed sets
     */
    public TaskAssignment(
            int taskId, List<UnitRef> units, List<Plan> sweepPlans, List<Integer> slots) {
        this(taskId, units, sweepPlans, slots, closedSetsOf(sweepPlans));
    }

    /**
     * @param closedSets the blocks every plan of each partition holds, which the slots never claim
     */
    public TaskAssignment(
            int taskId,
            List<UnitRef> units,
            List<Plan> sweepPlans,
            List<Integer> slots,
            Map<String, IntervalSet> closedSets) {
        this.taskId = taskId;
        this.closedSets = Map.copyOf(closedSets);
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

    /** The union of every plan's closed set, by partition: the blocks that belong to the tiles. */
    public Map<String, IntervalSet> closedSets() {
        return closedSets;
    }

    /** The union of the plans' closed sets, by partition. */
    public static Map<String, IntervalSet> closedSetsOf(List<Plan> plans) {
        Map<String, IntervalSet> closed = new TreeMap<>();
        for (Plan plan : plans) {
            closed.merge(plan.partition(), plan.closedSet(), IntervalSet::union);
        }
        return closed;
    }

    /** Every plan of the sweeps of its units, its own included. */
    public List<Plan> sweepPlans() {
        return sweepPlans;
    }

    /**
     * Every plan of {@code plan}'s sweep, by plan index.
     *
     * @throws IllegalArgumentException if the plan isn't one of this task's, or its sweep's plans
     *     aren't numbered 0, 1, …
     */
    public List<Plan> sweepOf(Plan plan) {
        List<Plan> sweep = new ArrayList<>();
        for (Plan other : sweepPlans) {
            if (other.partition().equals(plan.partition()) && other.sweep() == plan.sweep()) {
                sweep.add(other);
            }
        }
        sweep.sort(Comparator.comparingInt(Plan::index));
        for (int i = 0; i < sweep.size(); i++) {
            if (sweep.get(i).index() != i) {
                throw new IllegalArgumentException("plans " + sweep + " aren't numbered from 0");
            }
        }
        if (!sweep.contains(plan)) {
            throw new IllegalArgumentException(plan + " isn't a plan of " + this);
        }
        return sweep;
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
