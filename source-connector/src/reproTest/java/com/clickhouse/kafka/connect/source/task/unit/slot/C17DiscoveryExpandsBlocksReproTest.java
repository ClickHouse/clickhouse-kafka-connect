package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.lang.management.ManagementFactory;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * C17: slot discovery expands every undelivered block of a slot into its own {@code IntervalSet}
 * range ({@code Slots.toBlocks} in {@code SlotDiscovery.find}), and each {@code SlotScanner.next}
 * converts the whole set back to positions and to blocks again before capping it at 1,000, so a
 * scan and a pick cost memory and time in the number of undelivered blocks, not in ranges.
 *
 * <p>Scenario: one merged part spans blocks 0 to 16,000,000 (on plain MergeTree block numbers are
 * table-wide, so a long outage or a high insert rate makes such a range), none delivered: one slot
 * has 1,000,000 pending positions in a single range. One scan and one merged-away pick must
 * allocate a bounded amount (here under 4 MiB, for a pick of 1,000 blocks), whatever the range. The
 * heap allocated by the thread is read from {@code com.sun.management.ThreadMXBean}.
 *
 * <p>Fails until C17 is fixed.
 */
class C17DiscoveryExpandsBlocksReproTest {

    private static final int SLOT = 5;
    private static final long POSITIONS = 1_000_000;
    private static final long MAX_BYTES = 4L << 20;

    @Test
    void aScanAndAPickCostTheRangesNotTheBlocks() {
        com.sun.management.ThreadMXBean threads =
                (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        assumeTrue(threads.isThreadAllocatedMemorySupported());
        threads.setThreadAllocatedMemoryEnabled(true);
        long last = Slots.COUNT * POSITIONS - 1;
        Part merged = new Part("p_0_" + last + "_3", "p", 0, last, 3, last + 1, "m");
        SlotScanner scanner =
                new SlotScanner(
                        new SlotSources(
                                List.of(SLOT),
                                () -> List.of(merged),
                                p -> IntervalSet.empty(),
                                new SlotBook(SlotProgress::empty),
                                () -> 0L,
                                1_000,
                                100_000,
                                true,
                                new FakeSliceSources()));

        long thread = Thread.currentThread().getId();
        long before = threads.getThreadAllocatedBytes(thread);
        SlotWork pick = scanner.next(false).orElseThrow();
        long allocated = threads.getThreadAllocatedBytes(thread) - before;

        assertEquals(ReadUnit.MAX_CLOSED_SET_RANGES, pick.blocks().count(), "a capped pick");
        assertTrue(
                allocated < MAX_BYTES,
                "C17: one scan and one pick of "
                        + pick.blocks().count()
                        + " blocks allocated "
                        + allocated / (1 << 20)
                        + " MiB for one slot's "
                        + POSITIONS
                        + " pending blocks in a single range: discovery and next() expand every"
                        + " undelivered block instead of working on position ranges");
    }
}
