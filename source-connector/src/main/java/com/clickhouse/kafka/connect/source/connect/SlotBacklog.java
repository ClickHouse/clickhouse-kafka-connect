package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.port.TaskEvents;
import com.clickhouse.kafka.connect.source.task.unit.SlotBook;
import com.clickhouse.kafka.connect.source.task.unit.SlotDiscovery;
import com.clickhouse.kafka.connect.source.task.unit.SlotWork;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The lag of a task's slots: after each scan of the parts, each partition's blocks still to be
 * delivered and the lowest of them, reported to the task's events. Found the way the slots find
 * their work, from the same parts, so the two never disagree.
 */
final class SlotBacklog {

    private SlotBacklog() {}

    /** {@code activeParts}, reporting the backlog each time it's read. */
    static Supplier<List<Part>> reporting(
            Supplier<List<Part>> activeParts,
            List<Integer> slots,
            Function<String, IntervalSet> closedSets,
            SlotBook book,
            TaskEvents events) {
        if (events == TaskEvents.NONE) {
            return activeParts;
        }
        return () -> {
            List<Part> parts = activeParts.get();
            report(parts, SlotDiscovery.find(slots, parts, closedSets, book::progress), events);
            return parts;
        };
    }

    // every partition with a visible part is reported, so one caught up shows zero
    private static void report(List<Part> parts, List<SlotWork> work, TaskEvents events) {
        Map<String, long[]> byPartition = new LinkedHashMap<>();
        for (Part part : parts) {
            byPartition.putIfAbsent(part.partitionId(), new long[] {0, -1});
        }
        for (SlotWork w : work) {
            long[] backlog = byPartition.get(w.partition());
            long oldest = w.blocks().min().orElseThrow();
            backlog[0] += w.blocks().count();
            backlog[1] = backlog[1] < 0 ? oldest : Math.min(backlog[1], oldest);
        }
        byPartition.forEach((partition, b) -> events.backlog(partition, b[0], b[1]));
    }
}
