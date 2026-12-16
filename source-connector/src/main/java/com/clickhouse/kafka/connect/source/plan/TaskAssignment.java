package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.List;

/** One task's work: its units, largest first, and the plans they belong to. */
public final class TaskAssignment {

    private final int taskId;
    private final List<UnitRef> units;
    private final List<Plan> plans;

    public TaskAssignment(int taskId, List<UnitRef> units) {
        this.taskId = taskId;
        this.units = List.copyOf(units);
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

    /** The plans of its units, in the order the units first name them. */
    public List<Plan> plans() {
        return plans;
    }

    @Override
    public String toString() {
        return "task " + taskId + " " + units;
    }
}
