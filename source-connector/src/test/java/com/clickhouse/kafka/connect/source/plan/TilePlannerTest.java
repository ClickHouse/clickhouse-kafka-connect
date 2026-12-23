package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TilePlannerTest {

    private static final long W = 1_000;
    private static final IntervalSet CLOSED = IntervalSet.parse("1-10");
    private static final List<List<String>> ID = List.of(List.of("id", "UInt64"));

    private static Mark mark(long rows, Long... key) {
        return new Mark(
                "all_1_10_1",
                rows,
                Optional.of(
                        java.util.Arrays.stream(key)
                                .map(String::valueOf)
                                .collect(Collectors.toList())));
    }

    private static Mark noCut(long rows) {
        return new Mark("all_1_10_1", rows, Optional.empty());
    }

    private static List<Plan> plan(List<List<String>> key, List<Mark> marks) {
        return new TilePlanner(W).plan("all", 0, CLOSED, key, marks, Map.of());
    }

    private static List<PlanUnit> units(List<Plan> plans) {
        return plans.stream().flatMap(p -> p.units().stream()).collect(Collectors.toList());
    }

    // whether a one-column key value lies in a unit's range (lo inclusive, hi exclusive)
    private static boolean contains(PlanUnit unit, long value) {
        KeyRange r = unit.range();
        if (unit.extraPredicate().isPresent()) {
            return false;
        }
        boolean aboveLo = r.lower().map(lo -> value >= Long.parseLong(lo.get(0))).orElse(true);
        boolean belowHi = r.upper().map(hi -> value < Long.parseLong(hi.get(0))).orElse(true);
        return aboveLo && belowHi;
    }

    @Test
    void tilesStayUnderNinetyPercentOfW() {
        List<Mark> marks = new ArrayList<>();
        for (long k = 0; k < 100; k++) {
            marks.add(mark(100, k * 10));
        }
        List<PlanUnit> units = units(plan(ID, marks));
        assertEquals(12, units.size(), units.toString());
        for (PlanUnit unit : units) {
            assertTrue(unit.estimatedRows() <= 900, unit.toString());
        }
        assertEquals(10_000, units.stream().mapToLong(PlanUnit::estimatedRows).sum());
    }

    @Test
    void everyKeyFallsInExactlyOneTile() {
        Random random = new Random(7);
        for (int run = 0; run < 50; run++) {
            List<Mark> marks = new ArrayList<>();
            long key = random.nextInt(5);
            for (int i = 0; i < 1 + random.nextInt(80); i++) {
                key += random.nextInt(3); // repeated first keys too
                marks.add(mark(1 + random.nextInt(700), key));
            }
            List<PlanUnit> units = units(plan(ID, marks));
            for (long value = -2; value <= key + 2; value++) {
                long v = value;
                assertEquals(
                        1,
                        units.stream().filter(u -> contains(u, v)).count(),
                        "value " + v + " in " + units);
            }
        }
    }

    @Test
    void unitsAreNumberedFromZeroInKeyOrder() {
        List<Mark> marks = List.of(mark(800, 1L), mark(800, 2L), mark(800, 3L));
        List<PlanUnit> units = units(plan(ID, marks));
        for (int i = 0; i < units.size(); i++) {
            assertEquals(i, units.get(i).index());
        }
        assertEquals(Optional.empty(), units.get(0).range().lower());
        assertEquals(Optional.empty(), units.get(units.size() - 1).range().upper());
    }

    @Test
    void aHotKeyValueStaysOneTile() {
        List<Mark> marks = List.of(mark(900, 5L), mark(900, 5L), mark(900, 5L), mark(10, 6L));
        List<PlanUnit> units = units(plan(ID, marks));
        assertEquals(2, units.size(), units.toString());
        assertEquals(2_700, units.get(0).estimatedRows());
    }

    @Test
    void nullableFirstKeyGetsAnEdgeUnit() {
        List<List<String>> key = List.of(List.of("n", "Nullable(Int32)"), List.of("id", "UInt64"));
        List<PlanUnit> units = units(plan(key, List.of(mark(800, 1L, 1L), mark(800, 5L, 2L))));
        List<String> edges =
                units.stream()
                        .flatMap(u -> u.extraPredicate().stream())
                        .collect(Collectors.toList());
        assertEquals(List.of("isNull(n)"), edges);
        for (PlanUnit unit : units) {
            if (unit.extraPredicate().isEmpty()) {
                assertTrue(
                        unit.range().lower().isPresent() || unit.range().upper().isPresent(),
                        "a range tile without a bound would also hold the NULL rows: " + unit);
            }
        }
    }

    @Test
    void floatKeyGetsNullAndNanUnits() {
        List<List<String>> key = List.of(List.of("f", "Nullable(Float64)"));
        List<String> edges =
                units(plan(key, List.of(mark(800, 1L), mark(800, 2L)))).stream()
                        .flatMap(u -> u.extraPredicate().stream())
                        .collect(Collectors.toList());
        assertEquals(List.of("isNull(f)", "isNaN(f)"), edges);
    }

    @Test
    void edgeValuesWithoutAnyCutPlanOneKeylessTile() {
        List<List<String>> key = List.of(List.of("f", "Float64"));
        List<Plan> plans = plan(key, List.of(noCut(500), noCut(500)));
        List<PlanUnit> units = units(plans);
        assertEquals(1, units.size(), units.toString());
        assertEquals(KeyRange.all(), units.get(0).range());
        assertEquals(Optional.empty(), units.get(0).extraPredicate());
        assertEquals(List.of(), plans.get(0).keyColumns());
    }

    @Test
    void keyStopsBeforeANullableOrUncuttableColumn() {
        assertEquals(
                1,
                TilePlanner.keyPrefix(
                        List.of(List.of("id", "UInt64"), List.of("n", "Nullable(Int32)"))));
        assertEquals(
                2,
                TilePlanner.keyPrefix(
                        List.of(
                                List.of("n", "Nullable(Int32)"),
                                List.of("id", "UInt64"),
                                List.of("f", "Float32"))));
        assertEquals(
                0,
                TilePlanner.keyPrefix(
                        List.of(List.of("a", "Array(UInt8)"), List.of("id", "UInt64"))));
        assertEquals(0, TilePlanner.keyPrefix(List.of()));
    }

    @Test
    void tableWithoutSortKeyIsOneTile() {
        List<PlanUnit> units = units(plan(List.of(), List.of(noCut(5_000))));
        assertEquals(1, units.size());
        assertEquals(KeyRange.all(), units.get(0).range());
        assertEquals(5_000, units.get(0).estimatedRows());
    }

    @Test
    void emptyPartitionIsOneEmptyTile() {
        List<PlanUnit> units = units(plan(ID, List.of()));
        assertEquals(1, units.size());
        assertEquals(0, units.get(0).estimatedRows());
    }

    @Test
    void largePartitionSplitsIntoPlansOf2048Units() {
        List<Mark> marks = new ArrayList<>();
        for (long k = 0; k < 5_000; k++) {
            marks.add(mark(900, k));
        }
        List<Plan> plans = plan(ID, marks);
        assertEquals(3, plans.size());
        assertEquals(
                List.of(0, 1, 2), plans.stream().map(Plan::index).collect(Collectors.toList()));
        assertEquals(Plan.MAX_UNITS, plans.get(0).units().size());
        assertEquals(5_000, units(plans).size());
        for (Plan p : plans) {
            assertEquals(CLOSED, p.closedSet());
            assertEquals(0, p.units().get(0).index());
        }
    }

    @Test
    void longKeyValuesSplitPlansBySize() {
        String longValue = "x".repeat(400);
        List<Mark> marks = new ArrayList<>();
        for (int k = 0; k < 2_000; k++) {
            marks.add(
                    new Mark(
                            "all_1_10_1",
                            900,
                            Optional.of(
                                    List.of("'" + longValue + String.format("%05d", k) + "'"))));
        }
        List<Plan> plans = plan(List.of(List.of("s", "String")), marks);
        assertTrue(plans.size() > 1, "a plan of 2,000 units of 400-byte keys passes the cap");
        for (Plan p : plans) {
            assertTrue(
                    TilePlanner.estimatedEntryBytes(p) <= TilePlanner.MAX_PLAN_BYTES,
                    "plan " + p.index());
        }
    }

    @Test
    void edgeUnitsCarryTheRowsOfGranulesWithoutACut() {
        List<List<String>> key = List.of(List.of("n", "Nullable(Int32)"));
        List<PlanUnit> units =
                units(plan(key, List.of(mark(800, 1L), mark(800, 2L), noCut(5_000), noCut(5_000))));
        PlanUnit edge = units.get(units.size() - 1);
        assertEquals(Optional.of("isNull(n)"), edge.extraPredicate());
        assertEquals(10_000, edge.estimatedRows());
    }

    @Test
    void noPlanIsEverEmpty() {
        List<Mark> marks = new ArrayList<>();
        // the long value is a cut, so a unit bounded by it alone is over the size budget
        marks.add(mark(900, 1L));
        marks.add(
                new Mark("all_1_10_1", 900, Optional.of(List.of("'" + "x".repeat(150_000) + "'"))));
        for (Plan p : plan(List.of(List.of("s", "String")), marks)) {
            assertTrue(!p.units().isEmpty(), "plan " + p.index());
        }
    }
}
