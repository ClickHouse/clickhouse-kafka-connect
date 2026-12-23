package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.SlotProgress;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * Each slot's delivered blocks per partition: as committed, read once when the partition is first
 * seen (after fencing the offsets are final), then as this task delivers. A unit's blocks are
 * promoted only when its batch is handed to Connect.
 */
public final class SlotBook {

    private final BiFunction<String, Integer, SlotProgress> committed;
    private final Map<String, SlotProgress> delivered = new HashMap<>();

    /**
     * @param committed a slot's committed progress in a partition, or its empty progress
     */
    public SlotBook(BiFunction<String, Integer, SlotProgress> committed) {
        this.committed = committed;
    }

    public SlotProgress progress(String partition, int slot) {
        return delivered.computeIfAbsent(
                partition + "/" + slot, k -> committed.apply(partition, slot));
    }

    void promote(SlotProgress progress) {
        delivered.put(progress.partition() + "/" + progress.slot(), progress);
    }
}
