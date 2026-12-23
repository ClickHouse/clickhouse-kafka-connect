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
import java.util.Optional;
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
    void unitsGoInRunsOfAboutAnEvenShareOfTheRows() {
        Plan plan = plan("202610", 100, 100, 100, 100, 100, 100, 100, 100);
        List<TaskAssignment> tasks = assign(List.of(plan), 4);
        assertEquals(
                List.of(200L, 200L, 200L, 200L),
                tasks.stream().map(TaskAssignerTest::rows).collect(Collectors.toList()));
        assertEquals(
                List.of(2, 3),
                tasks.get(1).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
        for (int i = 0; i < tasks.size(); i++) {
            assertEquals(i, tasks.get(i).taskId());
            assertEquals(List.of(plan), tasks.get(i).plans());
        }
    }

    // tiles are cut to about 0.9 W, so a run is within one tile of the even share
    @Test
    void eachRunIsWithinOneUnitOfAnEvenShare() {
        long[] rows = new long[97];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = 800 + (i * 37) % 200;
        }
        Plan plan = plan("202610", rows);
        long total = java.util.Arrays.stream(rows).sum();
        for (int tasks : new int[] {2, 3, 7, 16}) {
            for (TaskAssignment task : assign(List.of(plan), tasks)) {
                long share = total / tasks;
                assertTrue(Math.abs(rows(task) - share) <= 1_000, tasks + " tasks: " + rows(task));
            }
        }
    }

    @Test
    void aTaskReadsItsLargestUnitsFirst() {
        List<TaskAssignment> tasks = assign(List.of(plan("a", 10, 50, 30)), 1);
        assertEquals(
                List.of(1, 2, 0),
                tasks.get(0).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
    }

    @Test
    void neverMoreTasksThanUnits() {
        List<TaskAssignment> tasks = assign(List.of(plan("a", 10), plan("b", 20)), 8);
        assertEquals(2, tasks.size());
        assertEquals("a", tasks.get(0).units().get(0).partition());
        assertEquals(List.of(tasks.get(0).units().get(0).plan()), tasks.get(0).plans());
        assertEquals(List.of(tasks.get(1).units().get(0).plan()), tasks.get(1).heldPlans());
    }

    // a config holds its plans whole, so a task must hold few of them
    @Test
    void aTaskHoldsOnlyThePlansOfItsRun() {
        List<Plan> plans = new ArrayList<>();
        for (int p = 0; p < 8; p++) {
            plans.add(plan("20260" + p, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9));
        }
        for (TaskAssignment task : assign(plans, 4)) {
            assertTrue(task.heldPlans().size() <= 3, task.heldPlans().toString());
            assertEquals(task.heldPlans().size(), task.sweeps().size());
        }
    }

    private static Plan indexed(String partition, int index, long... rows) {
        List<PlanUnit> units = new ArrayList<>();
        for (int i = 0; i < rows.length; i++) {
            units.add(PlanUnit.tile(i, KeyRange.all(), rows[i]));
        }
        return Plan.of(partition, 0, index, IntervalSet.of(1), List.of(), units, Map.of());
    }

    // only one task holds every plan of a sweep of several; the others know their hashes
    @Test
    void oneTaskCarriesEachSweepOfSeveralPlans() {
        Plan first = indexed("a", 0, 9, 9, 9, 9);
        Plan second = indexed("a", 1, 9, 9, 9, 9);
        List<TaskAssignment> tasks = assign(List.of(first, second), 2);
        assertEquals(List.of(first, second), tasks.get(0).heldPlans());
        assertEquals(Optional.of(List.of(first, second)), tasks.get(0).carriedSweep(first));
        assertEquals(List.of(second), tasks.get(1).plans());
        assertEquals(List.of(second), tasks.get(1).heldPlans());
        assertEquals(Optional.empty(), tasks.get(1).carriedSweep(second));
        for (TaskAssignment task : tasks) {
            assertEquals(List.of("a/0/0", "a/0/1"), task.sweepOf(second).hashes());
        }
    }

    // the other tasks of the sweep wait for its carrier, so it carries before anything else
    @Test
    void aCarrierReadsItsLargestUnitOfTheSweepFirst() {
        Plan big = plan("a", 100, 100);
        Plan first = indexed("b", 0, 10, 5);
        Plan second = indexed("b", 1, 10);
        List<UnitRef> units = assign(List.of(big, first, second), 1).get(0).units();
        assertEquals(new UnitRef(first, 0), units.get(0));
        assertEquals(new UnitRef(big, 0), units.get(1));
    }

    @Test
    void anEmptyTableStillGetsOneTask() {
        List<TaskAssignment> tasks = assign(List.of(), 4);
        assertEquals(1, tasks.size());
        assertEquals(List.of(), tasks.get(0).units());
    }

    @Test
    void equalUnitsAreAssignedInPlanOrder() {
        List<TaskAssignment> tasks = assign(List.of(plan("a", 5, 5, 5)), 2);
        assertEquals(
                List.of(0, 1),
                tasks.get(0).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
        assertEquals(
                List.of(2),
                tasks.get(1).units().stream().map(UnitRef::unit).collect(Collectors.toList()));
    }

    @Test
    void slotsGoRoundTheTasks() {
        for (int tasks : new int[] {1, 2, 3, 4, 16, 20}) {
            List<TaskAssignment> assigned = assign(List.of(), tasks, true);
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
            for (TaskAssignment task : assign(List.of(plan("a", 5, 5)), tasks, true)) {
                for (int slot : task.slots()) {
                    assertTrue(owned.add(slot), "slot " + slot + " twice with " + tasks + " tasks");
                }
            }
            assertEquals(16, owned.size());
        }
    }

    @Test
    void tasksBeyondSixteenReadTilesOnly() {
        List<TaskAssignment> tasks = assign(List.of(plan("a", new long[20])), 20, true);
        assertEquals(20, tasks.size());
        assertEquals(List.of(), tasks.get(16).slots());
        assertEquals(List.of(0), tasks.get(0).slots());
    }

    @Test
    void snapshotModeHasNoSlots() {
        for (TaskAssignment task : assign(List.of(plan("a", 5, 5)), 4, false)) {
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
        List<TaskAssignment> tasks = assign(List.of(a, b), 4, true);
        assertEquals(List.of(a), tasks.get(0).heldPlans());
        assertEquals(List.of(b), tasks.get(1).heldPlans());
        assertEquals(List.of(), tasks.get(2).heldPlans());
        for (TaskAssignment task : tasks) {
            assertEquals(
                    Map.of("a", IntervalSet.of(1), "b", IntervalSet.parse("3-9")),
                    task.closedSets());
        }
    }

    @Test
    void withoutSlotsNoClosedSetsTravel() {
        for (TaskAssignment task : assign(List.of(plan("a", 5, 5)), 2, false)) {
            assertEquals(Map.of(), task.closedSets());
        }
    }

    private static List<TaskAssignment> assign(List<Plan> plans, int maxTasks) {
        return assign(plans, maxTasks, false);
    }

    private static List<TaskAssignment> assign(List<Plan> plans, int maxTasks, boolean slots) {
        return TaskAssigner.assign(
                plans, maxTasks, slots, p -> p.partition() + "/" + p.sweep() + "/" + p.index());
    }

    private static Plan round(String partition, int sweep, long... rows) {
        List<PlanUnit> units = new ArrayList<>();
        for (int i = 0; i < rows.length; i++) {
            units.add(PlanUnit.tile(i, KeyRange.all(), rows[i]));
        }
        return Plan.of(partition, sweep, 0, IntervalSet.of(40), List.of(), units, Map.of());
    }

    // the snapshot's tiles are done, so a round planned now must not land on the last task alone
    @Test
    void aRoundIsSpreadOverAllTasksWhateverTheSnapshotWeighs() {
        Plan snapshot = plan("202610", 1_000_000, 1_000_000, 1_000_000, 1_000_000);
        Plan round = round("202610", 1, 100, 100, 100, 100, 100, 100, 100, 100);
        Set<UnitRef> done = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            done.add(new UnitRef(snapshot, i));
        }
        List<TaskAssignment> tasks =
                TaskAssigner.assign(List.of(snapshot, round), done, 4, true, p -> "h" + p.sweep());
        for (TaskAssignment task : tasks) {
            assertEquals(200L, rows(task), task.toString());
            assertTrue(task.units().stream().allMatch(u -> u.plan().equals(round)));
            assertEquals(Map.of("202610", IntervalSet.parse("1,40")), task.closedSets());
            assertEquals(Map.of("202610", List.of(1)), task.rounds());
        }
    }

    @Test
    void committedUnitsAreLeftOutAndAFinishedRoundIsHeldByNoTask() {
        Plan round = round("202610", 2, 100, 100);
        Set<UnitRef> done = Set.of(new UnitRef(round, 0), new UnitRef(round, 1));
        List<TaskAssignment> tasks = TaskAssigner.assign(List.of(round), done, 2, true, p -> "h");
        for (TaskAssignment task : tasks) {
            assertEquals(List.of(), task.units());
            assertEquals(List.of(), task.heldPlans());
            assertEquals(Map.of("202610", IntervalSet.of(40)), task.closedSets());
            assertEquals(Map.of("202610", List.of(2)), task.rounds());
        }
    }
}
