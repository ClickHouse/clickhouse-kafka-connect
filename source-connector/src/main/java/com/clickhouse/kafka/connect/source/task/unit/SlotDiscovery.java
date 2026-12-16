package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * The new work of a task's slots, from the parts visible now (hld-v4 §8.2): every block of an owned
 * slot that no closed set holds and the slot hasn't delivered. A block not visible yet (a hole)
 * simply isn't pending; it's never given up on.
 */
public final class SlotDiscovery {

    private SlotDiscovery() {}

    /**
     * @param closedSets the blocks of every plan of a partition: the tiles own them
     * @param delivered a slot's progress in a partition, as committed or delivered in this task
     */
    public static List<SlotWork> find(
            List<Integer> slots,
            List<Part> activeParts,
            Function<String, IntervalSet> closedSets,
            BiFunction<String, Integer, SlotProgress> delivered) {
        List<SlotWork> work = new ArrayList<>();
        for (Part part : activeParts) {
            IntervalSet blocks = IntervalSet.range(part.minBlock(), part.maxBlock());
            IntervalSet closed = closedSets.apply(part.partitionId());
            for (int slot : slots) {
                IntervalSet pending =
                        Slots.positionsWithin(slot, blocks)
                                .minus(Slots.positionsWithin(slot, closed))
                                .minus(delivered.apply(part.partitionId(), slot).positions());
                if (!pending.isEmpty()) {
                    work.add(new SlotWork(part, slot, Slots.toBlocks(slot, pending)));
                }
            }
        }
        return work;
    }
}
