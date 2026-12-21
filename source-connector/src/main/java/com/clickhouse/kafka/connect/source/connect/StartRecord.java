package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StartSet;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import java.util.UUID;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * The one control record of {@code incremental} mode: it carries the table's start entry, the
 * blocks present at the first start, which are never sent. It goes to its own topic and has a
 * unique identity, so it never equals a data record.
 */
final class StartRecord {

    static final String CONTROL_TOPIC_SUFFIX = ".control";
    private static final String VALUE = "start set recorded";

    private StartRecord() {}

    /**
     * @param epoch the configured epoch, which the total-loss tripwire reads back
     */
    static SourceRecord of(String table, String topic, StartSet start, long epoch) {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(RecordBuilder.ID_HEADER, "start:" + UUID.randomUUID());
        headers.addString(RecordBuilder.EPOCH_HEADER, Long.toString(epoch));
        return new SourceRecord(
                OffsetKeys.start(table),
                OffsetCodec.encode(start),
                topic,
                null,
                null,
                null,
                Schema.STRING_SCHEMA,
                VALUE,
                null,
                headers);
    }
}
