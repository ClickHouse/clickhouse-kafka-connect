package com.clickhouse.kafka.connect.source.connect.record;

import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * One row converted into its record's topic, key, value and headers, while its unit is still being
 * read. The source partition and offset come once the unit is read whole: they depend on its row
 * count and on what it commits.
 */
public final class RowRecord {

    private final String topic;
    private final Schema keySchema;
    private final Object key;
    private final Schema valueSchema;
    private final Object value;
    private final Headers headers;

    RowRecord(
            String topic,
            Schema keySchema,
            Object key,
            Schema valueSchema,
            Object value,
            Headers headers) {
        this.topic = topic;
        this.keySchema = keySchema;
        this.key = key;
        this.valueSchema = valueSchema;
        this.value = value;
        this.headers = headers;
    }

    /** The record, made once per row: it takes this row's headers as they are. */
    public SourceRecord toRecord(
            Map<String, ?> sourcePartition, Map<String, ?> sourceOffset, long timestampMs) {
        return new SourceRecord(
                sourcePartition,
                sourceOffset,
                topic,
                null,
                keySchema,
                key,
                valueSchema,
                value,
                timestampMs,
                headers);
    }
}
