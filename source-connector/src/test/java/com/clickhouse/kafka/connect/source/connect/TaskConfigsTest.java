package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TaskConfigsTest {

    private static final Plan PLAN =
            Plan.of(
                    "202610",
                    0,
                    0,
                    IntervalSet.parse("1-65,67-131"),
                    List.of(List.of("tenant", "UInt32")),
                    List.of(
                            PlanUnit.tile(0, KeyRange.between(List.of(), false, List.of("7")), 900),
                            PlanUnit.tile(
                                    1, KeyRange.between(List.of("7"), false, List.of()), 800)),
                    Map.of("202610_1_65_3", "abc"));

    @Test
    void taskConfigRoundTrips() {
        Map<String, String> connector = Map.of("clickhouse.table", "orders");
        TaskAssignment task = TaskAssigner.assign(List.of(PLAN), 1).get(0);
        Map<String, String> config = TaskConfigs.encode(connector, task);
        assertEquals("orders", config.get("clickhouse.table"));
        assertEquals("0", config.get(TaskConfigs.TASK_ID));
        TaskAssignment decoded = TaskConfigs.decode(config);
        assertEquals(task.taskId(), decoded.taskId());
        assertEquals(task.units(), decoded.units());
        assertEquals(task.plans(), decoded.plans());
    }

    @Test
    void anUnreadableAssignmentStopsTheTask() {
        Map<String, String> config =
                new HashMap<>(
                        TaskConfigs.encode(Map.of(), TaskAssigner.assign(List.of(PLAN), 1).get(0)));
        config.put(TaskConfigs.ASSIGNMENT, "{\"plans\": [\"{}\"], \"units\": []}");
        assertThrows(IdentityConflictException.class, () -> TaskConfigs.decode(config));
    }

    @Test
    void taskConfigRoundTripsSlots() {
        TaskAssignment task = TaskAssigner.assign(List.of(PLAN), 4, true).get(1);
        assertEquals(
                List.of(1, 5, 9, 13),
                TaskConfigs.decode(TaskConfigs.encode(Map.of(), task)).slots());
    }

    @Test
    void taskConfigRoundTripsTheClosedSetsAsIntervalStrings() {
        TaskAssignment task = TaskAssigner.assign(List.of(PLAN), 4, true).get(2);
        Map<String, String> config = TaskConfigs.encode(Map.of(), task);
        assertTrue(config.get(TaskConfigs.ASSIGNMENT).contains("\"202610\":\"1-65,67-131\""));
        TaskAssignment decoded = TaskConfigs.decode(config);
        assertEquals(Map.of("202610", IntervalSet.parse("1-65,67-131")), decoded.closedSets());
        assertEquals(task.sweepPlans(), decoded.sweepPlans());
    }
}
