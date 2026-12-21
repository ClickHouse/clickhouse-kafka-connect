package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class SlotDiscoveryTest {

    private static Part fresh(long block) {
        return new Part("p_" + block + "_" + block + "_0", "p", block, block, 0, 10, "h" + block);
    }

    private static Part merged(long min, long max) {
        return new Part("p_" + min + "_" + max + "_1", "p", min, max, 1, 100, "m");
    }

    private final Map<Integer, SlotProgress> delivered = new HashMap<>();

    private List<SlotWork> find(List<Integer> slots, IntervalSet closed, Part... parts) {
        return SlotDiscovery.find(
                slots,
                List.of(parts),
                partition -> closed,
                (partition, slot) ->
                        delivered.getOrDefault(slot, SlotProgress.empty(partition, slot)));
    }

    private static List<Integer> all() {
        List<Integer> slots = new ArrayList<>();
        for (int s = 0; s < Slots.COUNT; s++) {
            slots.add(s);
        }
        return slots;
    }

    @Test
    void blocksOfOtherSlotsAreNeverPending() {
        int slot = Slots.slotOf(40);
        List<SlotWork> work =
                find(List.of(slot), IntervalSet.empty(), fresh(40), fresh(41), merged(42, 80));
        for (SlotWork w : work) {
            assertEquals(slot, w.slot());
            for (long[] range : w.blocks().ranges()) {
                for (long b = range[0]; b <= range[1]; b++) {
                    assertEquals(slot, Slots.slotOf(b), "block " + b);
                }
            }
        }
        assertTrue(work.stream().anyMatch(w -> w.fresh() && w.part().equals("p_40_40_0")));
    }

    @Test
    void closedSetBlocksBelongToTheTiles() {
        List<SlotWork> work = find(all(), IntervalSet.parse("1-100"), merged(1, 100), fresh(101));
        assertEquals(1, work.size(), work.toString());
        assertEquals(IntervalSet.of(101), work.get(0).blocks());
    }

    @Test
    void aHoleStaysPendingUntilItsPartAppears() {
        // block 4 is still committing while 5 is visible
        List<Long> first =
                find(all(), IntervalSet.empty(), fresh(3), fresh(5)).stream()
                        .map(w -> w.blocks().ranges().get(0)[0])
                        .sorted()
                        .collect(Collectors.toList());
        assertEquals(List.of(3L, 5L), first);
        delivered.put(
                Slots.slotOf(3),
                SlotProgress.empty("p", Slots.slotOf(3)).withBlock(3, IntervalSet.empty()));
        delivered.put(
                Slots.slotOf(5),
                SlotProgress.empty("p", Slots.slotOf(5)).withBlock(5, IntervalSet.empty()));
        List<SlotWork> later = find(all(), IntervalSet.empty(), fresh(3), fresh(4), fresh(5));
        assertEquals(1, later.size(), later.toString());
        assertEquals(IntervalSet.of(4), later.get(0).blocks());
    }

    @Test
    void mergedAwayBlocksAreGroupedByHoldingPartAndSlot() {
        List<SlotWork> work = find(all(), IntervalSet.empty(), merged(1, 64));
        assertEquals(16, work.size());
        long blocks = 0;
        for (SlotWork w : work) {
            assertTrue(!w.fresh());
            assertEquals("p_1_64_1", w.part());
            blocks += w.blocks().size();
        }
        assertEquals(64, blocks);
    }

    @Test
    void aLargeMergedPartCostsRangesNotBlocks() {
        int slot = 3;
        long last = Slots.blockAt(slot, 625_000);
        // every block of the slot below the last one is delivered
        delivered.put(slot, SlotProgress.of("p", slot, IntervalSet.range(0, 624_999), Map.of()));
        List<SlotWork> work = find(List.of(slot), IntervalSet.empty(), merged(0, last));
        assertEquals(1, work.size(), work.toString());
        assertEquals(1, work.get(0).blocks().size());
    }

    @Test
    void manyPartsOverAFragmentedClosedSetAreFoundQuickly() {
        // 300 ranges of 16 blocks with gaps: every slot has a position in each
        IntervalSet closed = IntervalSet.empty();
        for (long i = 299; i >= 0; i--) {
            closed = closed.union(IntervalSet.range(32 * i, 32 * i + 15));
        }
        Part[] parts = new Part[300];
        for (int i = 0; i < parts.length; i++) {
            parts[i] = fresh(10_000 + i);
        }
        long started = System.nanoTime();
        List<SlotWork> work = find(all(), closed, parts);
        long ms = (System.nanoTime() - started) / 1_000_000;
        assertEquals(300, work.size());
        assertTrue(ms < 100, "300 parts over 300 closed ranges took " + ms + " ms");
    }
}
