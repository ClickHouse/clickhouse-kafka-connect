package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
}
