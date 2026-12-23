package com.clickhouse.kafka.connect.source.connect.planning;

import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.Map;
import java.util.Optional;

/**
 * What the planning keeps to its package, for the tests in {@code connect}: they drive the task
 * loop, so they can't live here, but they start tasks from a given assignment and read why a
 * connector asks for new configs.
 */
public final class PlanningAccess {

    private PlanningAccess() {}

    /** {@link TaskConfigs#encode}. */
    public static Map<String, String> encode(Map<String, String> connector, TaskAssignment task) {
        return TaskConfigs.encode(connector, task);
    }

    /** {@link PlanStatus#reason}. */
    public static Optional<String> reason(PlanStatus status) {
        return status.reason();
    }
}
