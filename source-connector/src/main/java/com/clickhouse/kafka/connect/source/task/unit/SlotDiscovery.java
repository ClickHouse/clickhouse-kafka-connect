package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
        // a closed set is the same for every part of its partition: in slot space once per scan
        Map<String, IntervalSet> closedPositions = new HashMap<>();
        for (Part part : activeParts) {
            IntervalSet blocks = IntervalSet.range(part.minBlock(), part.maxBlock());
            for (int slot : slots) {
                String partition = part.partitionId();
                IntervalSet closed =
                        closedPositions.computeIfAbsent(
                                partition + "/" + slot,
                                k -> Slots.positionsWithin(slot, closedSets.apply(partition)));
                IntervalSet pending =
                        Slots.positionsWithin(slot, blocks)
                                .minus(closed)
                                .minus(delivered.apply(partition, slot).positions());
                if (!pending.isEmpty()) {
                    work.add(new SlotWork(part, slot, Slots.toBlocks(slot, pending)));
                }
            }
        }
        return work;
    }
}
