package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * C18 (part 1 of 2, with {@code connect.C18PartitionStateReproTest}): per-task in-memory state
 * grows without eviction. Here: {@code KeySlices.whole} keeps the id of every huge block read whole
 * for the life of the task, after the block is delivered.
 *
 * <p>Scenario: a table whose key can't be cut ({@code ORDER BY tuple()}: no key columns), W = 100.
 * Twenty inserts of 101 rows each arrive one after the other; each is planned, found unsliceable,
 * read whole as a fresh part, committed and promoted. Once every block is delivered nothing about
 * them needs to stay in {@code KeySlices}; now all twenty ids stay in {@code whole}.
 *
 * <p>The field is private, so it is read by reflection: rename it here if the fix renames it.
 *
 * <p>Fails until C18 is fixed.
 */
class C18KeySlicesWholeReproTest {

    private static final int SLOT = 5;
    private static final long W = 100;
    private static final int INSERTS = 20;

    @Test
    void aDeliveredBlockReadWholeLeavesNoTraceInKeySlices() throws ReflectiveOperationException {
        FakeSliceSources slices = new FakeSliceSources();
        slices.keyColumns.clear(); // ORDER BY tuple(): no key slices
        List<Part> parts = new ArrayList<>();
        SlotScanner scanner =
                new SlotScanner(
                        new SlotSources(
                                List.of(SLOT),
                                () -> List.copyOf(parts),
                                p -> IntervalSet.empty(),
                                new SlotBook(SlotProgress::empty),
                                () -> 0L,
                                0,
                                W,
                                false,
                                slices));
        SlotPolicy fresh = new SlotPolicy(UnitKind.INCREMENTAL_FRESH, scanner);

        for (int i = 0; i < INSERTS; i++) {
            long block = Slots.blockAt(SLOT, i);
            parts.add(
                    new Part("p_" + block + "_" + block + "_0", "p", block, block, 0, W + 1, "h"));
            WorkItem item = fresh.next().orElseThrow();
            assertEquals(
                    UnitKind.INCREMENTAL_FRESH, item.kind(), "setup: read whole as a fresh part");
            fresh.readUnit(item);
            fresh.commit(item, (int) (W + 1));
            fresh.completed(item);
        }
        scanner.rescan();
        assertTrue(fresh.next().isEmpty(), "setup: every block is delivered");

        Set<?> whole = whole(scanner.slices());
        assertTrue(
                whole.isEmpty(),
                "C18: KeySlices.whole still holds "
                        + whole.size()
                        + " ids of huge blocks read whole and delivered (one per huge insert, never"
                        + " evicted): "
                        + whole);
    }

    private static Set<?> whole(KeySlices slices) throws ReflectiveOperationException {
        Field field = KeySlices.class.getDeclaredField("whole");
        field.setAccessible(true);
        return (Set<?>) field.get(slices);
    }
}
