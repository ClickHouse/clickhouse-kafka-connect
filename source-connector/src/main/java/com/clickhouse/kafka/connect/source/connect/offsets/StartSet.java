package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import java.util.Map;
import java.util.TreeMap;

/**
 * In {@code incremental} mode, the blocks each partition had at the first start, which are never
 * sent. A partition it doesn't list started empty. An empty set is a recorded value too: the table
 * was empty.
 */
public final class StartSet {

    private final Map<String, IntervalSet> blocksByPartition;

    private StartSet(Map<String, IntervalSet> blocksByPartition) {
        this.blocksByPartition = blocksByPartition;
    }

    public static StartSet of(Map<String, IntervalSet> blocksByPartition) {
        return new StartSet(Map.copyOf(new TreeMap<>(blocksByPartition)));
    }

    public Map<String, IntervalSet> blocksByPartition() {
        return blocksByPartition;
    }

    /** The blocks of a partition never to send; empty for a partition this set doesn't list. */
    public IntervalSet blocks(String partition) {
        return blocksByPartition.getOrDefault(partition, IntervalSet.empty());
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof StartSet && blocksByPartition.equals(((StartSet) o).blocksByPartition);
    }

    @Override
    public int hashCode() {
        return blocksByPartition.hashCode();
    }

    @Override
    public String toString() {
        return "start set " + blocksByPartition;
    }
}
