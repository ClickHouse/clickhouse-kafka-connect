package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.connect.Assignments;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.ArrayList;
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
        TaskAssignment task = Assignments.of(List.of(PLAN), 1).get(0);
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
                        TaskConfigs.encode(Map.of(), Assignments.of(List.of(PLAN), 1).get(0)));
        config.put(TaskConfigs.ASSIGNMENT, "{\"plans\": [\"{}\"], \"units\": []}");
        assertThrows(IdentityConflictException.class, () -> TaskConfigs.decode(config));
    }

    @Test
    void taskConfigRoundTripsSlots() {
        TaskAssignment task = Assignments.of(List.of(PLAN), 4, true).get(1);
        assertEquals(
                List.of(1, 5, 9, 13),
                TaskConfigs.decode(TaskConfigs.encode(Map.of(), task)).slots());
    }

    @Test
    void taskConfigRoundTripsTheClosedSetsAsIntervalStrings() {
        TaskAssignment task = Assignments.of(List.of(PLAN), 4, true).get(2);
        Map<String, String> config = TaskConfigs.encode(Map.of(), task);
        assertTrue(config.get(TaskConfigs.ASSIGNMENT).contains("\"202610\":\"1-65,67-131\""));
        TaskAssignment decoded = TaskConfigs.decode(config);
        assertEquals(Map.of("202610", IntervalSet.parse("1-65,67-131")), decoded.closedSets());
        assertEquals(task.heldPlans(), decoded.heldPlans());
        assertEquals(task.sweeps(), decoded.sweeps());
    }

    @Test
    void taskConfigRoundTripsTheRoundsHandedOut() {
        Plan round =
                Plan.of(
                        "202610",
                        3,
                        0,
                        IntervalSet.parse("140-150"),
                        List.of(List.of("tenant", "UInt32")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 900)),
                        Map.of());
        TaskAssignment task = Assignments.of(List.of(PLAN, round), 3, true).get(2);
        assertEquals(Map.of("202610", List.of(3)), task.rounds());
        assertEquals(
                Map.of("202610", List.of(3)),
                TaskConfigs.decode(TaskConfigs.encode(Map.of(), task)).rounds());
    }

    private static Plan tiles(String partition, int index, int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(
                    PlanUnit.tile(
                            i, KeyRange.between(List.of(index + "" + i), false, List.of()), 900));
        }
        return Plan.of(
                partition,
                0,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("tenant", "UInt32")),
                list,
                Map.of());
    }

    private static int assignmentLength(TaskAssignment task) {
        return TaskConfigs.encode(Map.of(), task).get(TaskConfigs.ASSIGNMENT).length();
    }

    // 8 partitions of one plan each over 4 tasks: a config holds the plans of its own units only,
    // or every config would hold the whole table's plans
    @Test
    void aConfigHoldsOnlyThePlansOfItsOwnUnits() {
        List<Plan> plans = new ArrayList<>();
        for (int p = 0; p < 8; p++) {
            plans.add(tiles("20260" + p, 0, 10));
        }
        int whole = assignmentLength(Assignments.of(plans, 1, true).get(0));
        for (TaskAssignment task : Assignments.of(plans, 4, true)) {
            assertTrue(assignmentLength(task) < whole / 2, task + ": " + assignmentLength(task));
        }
    }
}
