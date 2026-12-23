package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

class SlotsTest {

    @Test
    void slotSpaceRoundTrip() {
        for (long b = 0; b <= 200_000; b++) {
            assertEquals(b, Slots.blockAt(Slots.slotOf(b), Slots.position(b)), "block " + b);
        }
    }

    @Test
    void positionsIncreaseWithBlocksWithinASlot() {
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            long previous = -1;
            for (long q = 0; q < 1_000; q++) {
                long block = Slots.blockAt(slot, q);
                assertTrue(block > previous);
                assertEquals(slot, Slots.slotOf(block));
                previous = block;
            }
        }
    }

    @Test
    void alignedGroupsArePermutations() {
        for (long group = 0; group < 1_000; group++) {
            TreeSet<Integer> slots = new TreeSet<>();
            for (long b = 16 * group; b < 16 * group + 16; b++) {
                slots.add(Slots.slotOf(b));
            }
            assertEquals(Slots.COUNT, slots.size(), "group " + group);
        }
    }

    @Test
    void rotatedSlotsSpreadRepeatingInsertPatterns() {
        List<Integer> tasks = new ArrayList<>();
        for (long b = 0; b <= 60; b += 4) {
            tasks.add(Slots.taskOf(Slots.slotOf(b), 4));
        }
        assertEquals(List.of(0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3), tasks);
    }

    @Test
    void slotFiveExample() {
        assertEquals(IntervalSet.range(0, 3), Slots.toPositions(5, IntervalSet.of(5, 20, 35, 50)));
        assertEquals(IntervalSet.of(5, 20, 35, 50), Slots.toBlocks(5, IntervalSet.range(0, 3)));
        assertEquals(668, Slots.toBlocks(5, IntervalSet.range(0, 41)).max().getAsLong());
    }

    @Test
    void toPositionsRejectsAnotherSlotsBlock() {
        assertThrows(IllegalArgumentException.class, () -> Slots.toPositions(5, IntervalSet.of(6)));
    }

    @Test
    void slotsBeyondTheTaskCountWrap() {
        assertEquals(1, Slots.taskOf(13, 3));
        assertThrows(IllegalArgumentException.class, () -> Slots.taskOf(16, 4));
        assertThrows(IllegalArgumentException.class, () -> Slots.taskOf(0, 0));
    }

    @Test
    void slotOfDoesNotOverflowAtTheTopOfLong() {
        long b = Long.MAX_VALUE;
        assertEquals(Math.floorMod(b % 16 + (b / 16) % 16, 16), Slots.slotOf(b));
        assertTrue(Slots.slotOf(b) >= 0);
    }

    @Test
    void negativeBlocksAndBadSlotsAreRefused() {
        assertThrows(IllegalArgumentException.class, () -> Slots.slotOf(-1));
        assertThrows(IllegalArgumentException.class, () -> Slots.blockAt(20, 0));
        assertThrows(
                IllegalArgumentException.class, () -> Slots.blockAt(5, Long.MAX_VALUE / 16 + 1));
    }

    @Test
    void toPositionsRefusesBeforeAllocating() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Slots.toPositions(5, IntervalSet.range(0, 50_000_000)));
    }

    @Test
    void positionsWithinMatchBlockByBlock() {
        java.util.Random random = new java.util.Random(3);
        for (int run = 0; run < 200; run++) {
            long a = random.nextInt(5_000);
            long b = a + random.nextInt(300);
            IntervalSet blocks = IntervalSet.range(a, b);
            for (int slot = 0; slot < Slots.COUNT; slot++) {
                IntervalSet expected = IntervalSet.empty();
                for (long block = a; block <= b; block++) {
                    if (Slots.slotOf(block) == slot) {
                        expected = expected.union(IntervalSet.of(Slots.position(block)));
                    }
                }
                assertEquals(
                        expected,
                        Slots.positionsWithin(slot, blocks),
                        a + "-" + b + " slot " + slot);
            }
        }
    }

    @Test
    void sizeCountsValues() {
        assertEquals(5, IntervalSet.parse("1-3,7,9").size());
        assertEquals(0, IntervalSet.empty().size());
    }
}
