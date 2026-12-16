package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Hands the units of the plans to tasks, largest first, each to the task with the fewest rows so
 * far (hld-v4 §8.3). Only the balance depends on it; any assignment is correct.
 */
public final class TaskAssigner {

    private TaskAssigner() {}

    /** At least one task, and never more than there are units. */
    public static List<TaskAssignment> assign(List<Plan> plans, int maxTasks) {
        List<UnitRef> units = new ArrayList<>();
        for (Plan plan : plans) {
            for (int i = 0; i < plan.units().size(); i++) {
                units.add(new UnitRef(plan, i));
            }
        }
        // stable: equal units keep plan order
        units.sort(Comparator.comparingLong(UnitRef::estimatedRows).reversed());
        int tasks = Math.max(1, Math.min(maxTasks, units.size()));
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
        List<TaskAssignment> result = new ArrayList<>();
        for (int t = 0; t < tasks; t++) {
            result.add(new TaskAssignment(t, assigned.get(t), sweepPlans(plans, assigned.get(t))));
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
