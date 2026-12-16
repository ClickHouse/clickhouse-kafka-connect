package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TaskAssignerTest {

    private static Plan plan(String partition, long... rows) {
        List<PlanUnit> units = new ArrayList<>();
        for (int i = 0; i < rows.length; i++) {
            units.add(PlanUnit.tile(i, KeyRange.all(), rows[i]));
        }
        return Plan.of(partition, 0, 0, IntervalSet.of(1), List.of(), units, Map.of());
    }

    private static long rows(TaskAssignment task) {
        return task.units().stream().mapToLong(UnitRef::estimatedRows).sum();
    }

    @Test
    void largestTilesGoFirstToTheLeastLoadedTask() {
        // hld-v4 §8.3 "Example: four tasks"
        Plan plan = plan("202610", 95_000, 90_000, 85_000, 80_000, 60_000, 50_000, 40_000, 30_000);
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(plan), 4);
        assertEquals(
                List.of(125_000L, 130_000L, 135_000L, 140_000L),
                tasks.stream().map(TaskAssignerTest::rows).collect(Collectors.toList()));
        assertEquals(
                List.of(0, 7),
                tasks.get(0).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
        for (int i = 0; i < tasks.size(); i++) {
            assertEquals(i, tasks.get(i).taskId());
            assertEquals(List.of(plan), tasks.get(i).plans());
        }
    }

    @Test
    void neverMoreTasksThanUnits() {
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(plan("a", 10), plan("b", 20)), 8);
        assertEquals(2, tasks.size());
        assertEquals("b", tasks.get(0).units().get(0).partition());
        assertEquals(List.of(tasks.get(0).units().get(0).plan()), tasks.get(0).plans());
    }

    @Test
    void anEmptyTableStillGetsOneTask() {
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(), 4);
        assertEquals(1, tasks.size());
        assertEquals(List.of(), tasks.get(0).units());
    }

    @Test
    void equalUnitsAreAssignedInPlanOrder() {
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(plan("a", 5, 5, 5)), 2);
        assertEquals(
                List.of(0, 2),
                tasks.get(0).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
        assertEquals(
                List.of(1),
                tasks.get(1).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
    }

    @Test
    void slotsGoRoundTheTasks() {
        for (int tasks : new int[] {1, 2, 3, 4, 16, 20}) {
            List<TaskAssignment> assigned = TaskAssigner.assign(List.of(), tasks, true);
            assertEquals(Math.min(tasks, 16), assigned.size(), tasks + " tasks");
            Set<Integer> all = new HashSet<>();
            for (TaskAssignment task : assigned) {
                for (int slot : task.slots()) {
                    assertEquals(task.taskId(), slot % assigned.size());
                    assertTrue(all.add(slot), "slot " + slot + " twice");
                }
            }
            assertEquals(16, all.size());
        }
    }

    // tasks.max 1 → 4 → 2: each generation hands every slot to exactly one task
    @Test
    void everyGenerationOwnsEachSlotOnce() {
        for (int tasks : new int[] {1, 4, 2}) {
            Set<Integer> owned = new HashSet<>();
            for (TaskAssignment task : TaskAssigner.assign(List.of(plan("a", 5, 5)), tasks, true)) {
                for (int slot : task.slots()) {
                    assertTrue(owned.add(slot), "slot " + slot + " twice with " + tasks + " tasks");
                }
            }
            assertEquals(16, owned.size());
        }
    }

    @Test
    void tasksBeyondSixteenReadTilesOnly() {
        List<TaskAssignment> tasks =
                TaskAssigner.assign(List.of(plan("a", new long[20])), 20, true);
        assertEquals(20, tasks.size());
        assertEquals(List.of(), tasks.get(16).slots());
        assertEquals(List.of(0), tasks.get(0).slots());
    }

    @Test
    void snapshotModeHasNoSlots() {
        for (TaskAssignment task : TaskAssigner.assign(List.of(plan("a", 5, 5)), 4, false)) {
            assertEquals(List.of(), task.slots());
        }
    }

    // a slot needs every closed set, not every plan: each task probes only its own sweeps
    @Test
    void slotTasksGetEveryClosedSetButOnlyTheirOwnSweeps() {
        Plan a = plan("a", 50);
        Plan b =
                Plan.of(
                        "b",
                        0,
                        0,
                        IntervalSet.parse("3-9"),
                        List.of(),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 40)),
                        Map.of());
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(a, b), 4, true);
        assertEquals(List.of(a), tasks.get(0).sweepPlans());
        assertEquals(List.of(b), tasks.get(1).sweepPlans());
        assertEquals(List.of(), tasks.get(2).sweepPlans());
        for (TaskAssignment task : tasks) {
            assertEquals(
                    Map.of("a", IntervalSet.of(1), "b", IntervalSet.parse("3-9")),
                    task.closedSets());
        }
    }

    @Test
    void withoutSlotsNoClosedSetsTravel() {
        for (TaskAssignment task : TaskAssigner.assign(List.of(plan("a", 5, 5)), 2, false)) {
            assertEquals(Map.of(), task.closedSets());
        }
    }
}
