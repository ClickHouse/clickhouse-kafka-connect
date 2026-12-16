package com.clickhouse.kafka.connect.source.task.unit;

import java.util.Map;

/**
 * What a unit's last record carries: the source partition and offset Connect commits with the
 * records, in one transaction.
 */
public final class Commit {

    private final Map<String, ?> sourcePartition;
    private final Map<String, ?> sourceOffset;

    public Commit(Map<String, ?> sourcePartition, Map<String, ?> sourceOffset) {
        this.sourcePartition = Map.copyOf(sourcePartition);
        this.sourceOffset = Map.copyOf(sourceOffset);
    }

    public Map<String, ?> sourcePartition() {
        return sourcePartition;
    }

    public Map<String, ?> sourceOffset() {
        return sourceOffset;
    }
}
