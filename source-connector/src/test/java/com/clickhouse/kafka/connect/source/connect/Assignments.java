package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.List;

/** The tasks' assignments as the connector makes them. */
public final class Assignments {

    private Assignments() {}

    public static List<TaskAssignment> of(List<Plan> plans, int maxTasks) {
        return of(plans, maxTasks, false);
    }

    public static List<TaskAssignment> of(List<Plan> plans, int maxTasks, boolean slots) {
        return TaskAssigner.assign(plans, maxTasks, slots, plan -> StoredPlan.of(plan).hash());
    }
}
