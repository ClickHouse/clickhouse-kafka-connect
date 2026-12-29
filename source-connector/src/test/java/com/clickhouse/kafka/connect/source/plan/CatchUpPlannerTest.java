package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class CatchUpPlannerTest {

    private static final long W = 100_000;
    private static final List<List<String>> ID = List.of(List.of("id", "UInt64"));
    private static final CatchUpPlanner DEFAULTS = new CatchUpPlanner(64, 5_000_000, W);

    private static Part fresh(long block, long rows) {
        return part(block, block, 0, rows);
    }

    private static Part part(long min, long max, int level, long rows) {
        String name = "p_" + min + "_" + max + "_" + level;
        return new Part(name, "p", min, max, level, rows, "h" + name);
    }

    private static List<Part> freshParts(long from, int count, long rows) {
        List<Part> parts = new ArrayList<>();
        for (long b = from; b < from + count; b++) {
            parts.add(fresh(b, rows));
        }
        return parts;
    }

    private static Backlog backlog(List<Part> parts) {
        return Backlog.of("p", parts, IntervalSet.empty(), List.of());
    }

    // B2: a round reads its parts whole, so it pays only for a large backlog
    @Test
    void roundsOnlyForLargeBacklogs() {
        assertTrue(DEFAULTS.due(backlog(freshParts(1, 64, 78_125))), "64 blocks, 5,000,000 rows");
        assertFalse(DEFAULTS.due(backlog(freshParts(1, 63, 100_000))), "63 blocks, 6.3M rows");
        assertFalse(DEFAULTS.due(backlog(freshParts(1, 64, 78_124))), "64 blocks, 4,999,936 rows");
        assertFalse(DEFAULTS.due(backlog(freshParts(1, 1_000, 10))), "many small blocks");
    }

    @Test
    void deliveredBlocksAndClosedSetsArentBacklog() {
        List<Part> parts = freshParts(1, 100, 100_000);
        List<SlotProgress> delivered = new ArrayList<>();
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            SlotProgress progress = SlotProgress.empty("p", slot);
            for (long b = 1; b <= 30; b++) {
                if (Slots.slotOf(b) == slot) {
                    progress = progress.withBlock(b, IntervalSet.empty());
                }
            }
            delivered.add(progress);
        }
        Backlog backlog = Backlog.of("p", parts, IntervalSet.range(31, 40), delivered);
        assertEquals(60, backlog.blocks());
        assertEquals(6_000_000, backlog.rows());
        assertEquals(
                IntervalSet.range(41, 100), CatchUpPlanner.cut(backlog, Long.MAX_VALUE).closedSet);
    }

    // a huge block with committed slices is its slot's to finish, never a round's
    @Test
    void aBlockBeingSlicedIsntBacklog() {
        List<Part> parts = freshParts(1, 100, 100_000);
        int slot = Slots.slotOf(50);
        List<SlotProgress> delivered =
                List.of(SlotProgress.empty("p", slot).withSlicing(50, "h1", IntervalSet.empty()));
        Backlog backlog = Backlog.of("p", parts, IntervalSet.empty(), delivered);
        assertEquals(99, backlog.blocks());
        assertFalse(CatchUpPlanner.cut(backlog, Long.MAX_VALUE).closedSet.contains(50));
    }

    // a part mostly delivered stays with the slots' merged-away reads: a round would read it whole
    @Test
    void aMergedPartMostlyDeliveredIsLeftToTheSlots() {
        Part merged = part(1, 100, 2, 10_000_000);
        List<SlotProgress> delivered = new ArrayList<>();
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            SlotProgress progress = SlotProgress.empty("p", slot);
            for (long b = 1; b <= 60; b++) {
                if (Slots.slotOf(b) == slot) {
                    progress = progress.withBlock(b, IntervalSet.empty());
                }
            }
            delivered.add(progress);
        }
        assertEquals(0, Backlog.of("p", List.of(merged), IntervalSet.empty(), delivered).blocks());
        Backlog half = Backlog.of("p", List.of(merged), IntervalSet.range(1, 50), List.of());
        assertEquals(50, half.blocks());
        assertEquals(5_000_000, half.rows());
    }

    @Test
    void theNextRoundIsOneAboveEverySweepAndNoneAfter63() {
        assertEquals(OptionalInt.of(1), CatchUpPlanner.nextRound(List.of()));
        assertEquals(OptionalInt.of(1), CatchUpPlanner.nextRound(List.of(0)));
        assertEquals(OptionalInt.of(8), CatchUpPlanner.nextRound(List.of(0, 7, 3)));
        assertEquals(OptionalInt.of(63), CatchUpPlanner.nextRound(List.of(62)));
        assertEquals(OptionalInt.empty(), CatchUpPlanner.nextRound(List.of(0, 63)));
    }

    // each fresh part: ten granules of a tenth of its rows, keys rising with the block
    private static Collection<Mark> marksOf(Part part) {
        List<Mark> marks = new ArrayList<>();
        for (int g = 0; g < 10; g++) {
            marks.add(
                    new Mark(
                            part.name(),
                            part.rows() / 10,
                            Optional.of(List.of(Long.toString(part.minBlock() * 10 + g)))));
        }
        return marks;
    }

    private static List<Mark> marks(Collection<Part> parts) {
        return parts.stream().flatMap(p -> marksOf(p).stream()).collect(Collectors.toList());
    }

    @Test
    void aRoundIsOnePlanOfItsBacklogPartsTilesOfAtMostW() {
        Backlog backlog = backlog(freshParts(1, 100, 60_000));
        Plan round = DEFAULTS.plan(backlog, 3, ID, CatchUpPlannerTest::marks).orElseThrow();
        assertEquals(3, round.sweep());
        assertEquals(0, round.index());
        assertEquals(IntervalSet.range(1, 100), round.closedSet());
        assertEquals(100, round.partFingerprints().size());
        assertTrue(round.units().size() <= Plan.MAX_ROUND_UNITS);
        for (PlanUnit unit : round.units()) {
            assertTrue(unit.estimatedRows() <= 90_000, unit.toString());
        }
        assertEquals(6_000_000, round.units().stream().mapToLong(PlanUnit::estimatedRows).sum());
    }

    // 255 units of 0.9 W: a larger backlog waits for the next round
    @Test
    void aRoundTakesTheFirstPartsUpTo255Units() {
        Backlog backlog = backlog(freshParts(1, 1_000, 60_000));
        Plan round = DEFAULTS.plan(backlog, 1, ID, CatchUpPlannerTest::marks).orElseThrow();
        assertTrue(round.units().size() <= Plan.MAX_ROUND_UNITS, round.units().size() + "");
        long last = round.closedSet().max().getAsLong();
        assertEquals(IntervalSet.range(1, last), round.closedSet());
        assertTrue(last > 300 && last < 1_000, "blocks 1-" + last);
    }

    @Test
    void aPartLargerThanARoundIsLeftToItsSlot() {
        Part huge = fresh(1, 30_000_000);
        List<Part> parts = new ArrayList<>(List.of(huge));
        parts.addAll(freshParts(2, 70, 80_000));
        Backlog backlog = backlog(parts);
        assertTrue(DEFAULTS.due(backlog));
        assertFalse(DEFAULTS.due(backlog(List.of(huge))));
        Plan round = DEFAULTS.plan(backlog, 1, ID, CatchUpPlannerTest::marks).orElseThrow();
        assertEquals(IntervalSet.range(2, 71), round.closedSet());
    }

    // a read names at most 1,000 block ranges
    @Test
    void aRoundsClosedSetStaysUnderTheRangeCap() {
        List<Part> parts = new ArrayList<>();
        for (long b = 1; b <= 4_000; b += 2) {
            parts.add(fresh(b, 100));
        }
        Backlog backlog = backlog(parts);
        Plan round =
                new CatchUpPlanner(64, 1_000, W)
                        .plan(backlog, 1, ID, CatchUpPlannerTest::marks)
                        .orElseThrow();
        assertEquals(1_000, round.closedSet().rangeCount());
    }

    @Test
    void noRoundWithoutAKeyToCutOn() {
        Backlog backlog = backlog(freshParts(1, 100, 60_000));
        assertEquals(
                Optional.empty(), DEFAULTS.plan(backlog, 1, List.of(), CatchUpPlannerTest::marks));
    }

    // the marks are read once, for the first cut, and narrowed for smaller ones
    @Test
    void theMarksAreReadOnce() {
        List<Set<String>> asked = new ArrayList<>();
        Backlog backlog = backlog(freshParts(1, 100, 60_000));
        DEFAULTS.plan(
                backlog,
                1,
                ID,
                parts -> {
                    asked.add(parts.stream().map(Part::name).collect(Collectors.toSet()));
                    return marks(parts);
                });
        assertEquals(1, asked.size());
        assertEquals(100, asked.get(0).size());
    }

    @Test
    void backlogsAreFoundPerPartition() {
        List<Part> parts = new ArrayList<>(freshParts(1, 3, 10));
        parts.add(new Part("q_9_9_0", "q", 9, 9, 0, 5, "h"));
        Map<String, Backlog> backlogs = Backlog.of(parts, p -> IntervalSet.empty(), p -> List.of());
        assertEquals(Set.of("p", "q"), backlogs.keySet());
        assertEquals(3, backlogs.get("p").blocks());
        assertEquals(5, backlogs.get("q").rows());
    }
}
