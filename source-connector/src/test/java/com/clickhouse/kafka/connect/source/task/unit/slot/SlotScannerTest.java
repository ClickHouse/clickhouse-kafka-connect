package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SlotScannerTest {

    private static final int SLOT = 5;

    @Test
    void aLongDeliveredHistoryStaysCheapToSubtract() {
        long delivered = 1_000_000;
        long block = Slots.blockAt(SLOT, delivered);
        Part fresh = new Part("p_" + block + "_" + block + "_0", "p", block, block, 0, 10, "h");
        SlotBook book =
                new SlotBook(
                        (partition, slot) ->
                                SlotProgress.of(
                                        partition,
                                        slot,
                                        IntervalSet.range(0, delivered - 1),
                                        Map.of()));
        SlotScanner scanner =
                new SlotScanner(
                        new SlotSources(
                                List.of(SLOT),
                                () -> List.of(fresh),
                                p -> IntervalSet.empty(),
                                book,
                                () -> 0L,
                                1_000,
                                1_000,
                                true,
                                new FakeSliceSources()));
        long started = System.nanoTime();
        for (int poll = 0; poll < 200; poll++) {
            assertEquals(IntervalSet.of(block), scanner.next(true).orElseThrow().blocks());
        }
        long ms = (System.nanoTime() - started) / 1_000_000;
        assertTrue(ms < 100, "200 polls took " + ms + " ms");
    }
}
