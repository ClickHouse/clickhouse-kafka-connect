package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The blocks of one partition that a sweep reads: those of its active parts when it is planned.
 * Blocks not visible then (a hole, a later insert) aren't in it; they belong to the slots.
 */
public final class ClosedSet {

    private final String partition;
    private final List<Part> parts;
    private final IntervalSet blocks;

    private ClosedSet(String partition, List<Part> parts) {
        this.partition = partition;
        this.parts = List.copyOf(parts);
        IntervalSet union = IntervalSet.empty();
        for (Part part : parts) {
            union = union.union(IntervalSet.range(part.minBlock(), part.maxBlock()));
        }
        this.blocks = union;
    }

    /** One closed set per partition that has active parts, by partition id. */
    public static List<ClosedSet> of(List<Part> activeParts) {
        Map<String, List<Part>> byPartition = new TreeMap<>();
        for (Part part : activeParts) {
            byPartition.computeIfAbsent(part.partitionId(), p -> new ArrayList<>()).add(part);
        }
        List<ClosedSet> sets = new ArrayList<>();
        byPartition.forEach((partition, parts) -> sets.add(new ClosedSet(partition, parts)));
        return sets;
    }

    /** The blocks of {@code closedSet} that any of the slots delivered. */
    public static IntervalSet overlap(IntervalSet closedSet, List<SlotProgress> slots) {
        IntervalSet overlap = IntervalSet.empty();
        for (SlotProgress slot : slots) {
            overlap = overlap.union(slot.deliveredWithin(closedSet));
        }
        return overlap;
    }

    public String partition() {
        return partition;
    }

    public List<Part> parts() {
        return parts;
    }

    public IntervalSet blocks() {
        return blocks;
    }

    long rows() {
        return parts.stream().mapToLong(Part::rows).sum();
    }

    /** Each part's {@code hash_of_all_files}, by part name. */
    public Map<String, String> fingerprints() {
        Map<String, String> fingerprints = new TreeMap<>();
        parts.forEach(p -> fingerprints.put(p.name(), p.hashOfAllFiles()));
        return fingerprints;
    }
}
