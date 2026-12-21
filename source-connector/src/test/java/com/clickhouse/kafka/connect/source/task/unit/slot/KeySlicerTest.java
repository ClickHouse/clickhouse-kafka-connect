package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class KeySlicerTest {

    private static final Part HUGE = new Part("p_41_41_0", "p", 41, 41, 0, 300_000, "h");
    private static final List<List<String>> KEY = List.of(List.of("id", "UInt64"));

    private static List<Mark> granules(Part part, int count, long rows) {
        List<Mark> marks = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            marks.add(new Mark(part.name(), rows, Optional.of(List.of(Long.toString(i * rows)))));
        }
        return marks;
    }

    @Test
    void aHugeBlockIsCutIntoSlicesOfAtMostWOverItsOwnBlock() {
        Plan slices =
                new KeySlicer(100_000).slices(HUGE, KEY, granules(HUGE, 37, 8_192)).orElseThrow();
        assertEquals(4, slices.units().size());
        assertEquals(IntervalSet.of(41), slices.closedSet());
        assertEquals(Map.of("p_41_41_0", "h"), slices.partFingerprints());
        assertEquals(Plan.SNAPSHOT_SWEEP, slices.sweep());
        long rows = 0;
        for (PlanUnit slice : slices.units()) {
            assertTrue(slice.estimatedRows() <= 100_000, slice.toString());
            rows += slice.estimatedRows();
        }
        assertEquals(37 * 8_192, rows);
    }

    // a Nullable first key: the NULL rows are a slice of their own
    @Test
    void edgeRowsGetASliceOfTheirOwn() {
        List<Mark> marks = granules(HUGE, 30, 8_192);
        marks.add(new Mark(HUGE.name(), 8_192, Optional.empty()));
        Plan slices =
                new KeySlicer(100_000)
                        .slices(HUGE, List.of(List.of("id", "Nullable(UInt64)")), marks)
                        .orElseThrow();
        PlanUnit last = slices.units().get(slices.units().size() - 1);
        assertEquals(Optional.of("isNull(id)"), last.extraPredicate());
    }

    @Test
    void aBlockWithoutAKeyOrMarksIsReadWhole() {
        KeySlicer slicer = new KeySlicer(100_000);
        assertEquals(Optional.empty(), slicer.slices(HUGE, List.of(), granules(HUGE, 37, 8_192)));
        assertEquals(Optional.empty(), slicer.slices(HUGE, KEY, List.of()));
        List<Mark> allNull = List.of(new Mark(HUGE.name(), 300_000, Optional.empty()));
        assertEquals(Optional.empty(), slicer.slices(HUGE, KEY, allNull));
    }

    // a single block above one plan's units (about 184M rows at W = 100,000)
    @Test
    void moreSlicesThanOnePlanHoldsIsReadWhole() {
        Part enormous = new Part("p_41_41_0", "p", 41, 41, 0, 3_000_000L, "h");
        assertEquals(
                Optional.empty(),
                new KeySlicer(1_000).slices(enormous, KEY, granules(enormous, 3_000, 1_000)));
    }

    @Test
    void onlyAFreshPartIsSliced() {
        Part merged = new Part("p_40_41_1", "p", 40, 41, 1, 300_000, "h");
        assertThrows(
                IllegalArgumentException.class,
                () -> new KeySlicer(100_000).slices(merged, KEY, granules(merged, 37, 8_192)));
    }
}
