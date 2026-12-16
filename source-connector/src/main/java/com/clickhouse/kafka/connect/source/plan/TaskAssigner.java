package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Hands the units of the plans to tasks, largest first, each to the task with the fewest rows so
 * far (hld-v4 §8.3). Only the balance depends on it; any assignment is correct.
 */
public final class TaskAssigner {

    private TaskAssigner() {}

    /** Tiles only: at least one task, and never more than there are units. */
    public static List<TaskAssignment> assign(List<Plan> plans, int maxTasks) {
        return assign(plans, maxTasks, false);
    }

    /**
     * With {@code slots}, the new blocks too: slot {@code s} goes to task {@code s mod tasks}, so
     * up to 16 tasks get slots and any beyond read tiles only (hld-v4 §8.3).
     */
    public static List<TaskAssignment> assign(List<Plan> plans, int maxTasks, boolean slots) {
        List<UnitRef> units = new ArrayList<>();
        for (Plan plan : plans) {
            for (int i = 0; i < plan.units().size(); i++) {
                units.add(new UnitRef(plan, i));
            }
        }
        // stable: equal units keep plan order
        units.sort(Comparator.comparingLong(UnitRef::estimatedRows).reversed());
        int forTiles = Math.min(maxTasks, units.size());
        int forSlots = slots ? Math.min(maxTasks, Slots.COUNT) : 1;
        int tasks = Math.max(1, Math.max(forTiles, forSlots));
        List<List<UnitRef>> assigned = new ArrayList<>();
        long[] load = new long[tasks];
        for (int t = 0; t < tasks; t++) {
            assigned.add(new ArrayList<>());
        }
        for (UnitRef unit : units) {
            int least = 0;
            for (int t = 1; t < tasks; t++) {
                if (load[t] < load[least]) {
                    least = t;
                }
            }
            assigned.get(least).add(unit);
            load[least] += unit.estimatedRows();
        }
        // a slot must know every closed set, or it could claim a tile's block
        Map<String, IntervalSet> closedSets = slots ? TaskAssignment.closedSetsOf(plans) : Map.of();
        List<TaskAssignment> result = new ArrayList<>();
        for (int t = 0; t < tasks; t++) {
            List<Integer> owned = new ArrayList<>();
            for (int slot = 0; slots && slot < Slots.COUNT; slot++) {
                if (Slots.taskOf(slot, tasks) == t) {
                    owned.add(slot);
                }
            }
            result.add(
                    new TaskAssignment(
                            t,
                            assigned.get(t),
                            sweepPlans(plans, assigned.get(t)),
                            owned,
                            closedSets));
        }
        return result;
    }

    private static List<Plan> sweepPlans(List<Plan> plans, List<UnitRef> units) {
        List<Plan> sweeps = new ArrayList<>();
        for (Plan plan : plans) {
            boolean touched =
                    units.stream()
                            .anyMatch(
                                    u ->
                                            u.plan().partition().equals(plan.partition())
                                                    && u.plan().sweep() == plan.sweep());
            if (touched) {
                sweeps.add(plan);
            }
        }
        return sweeps;
    }
}
