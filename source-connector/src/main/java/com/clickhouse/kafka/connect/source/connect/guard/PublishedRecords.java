package com.clickhouse.kafka.connect.source.connect.guard;

import java.util.OptionalLong;

/**
 * What the connector already sent to a topic, as a consumer reads it back; the Kafka adapter reads
 * the topic's last committed records.
 */
public interface PublishedRecords {

    /**
     * The highest epoch ({@code ch.ep}) among the last committed records of each partition of
     * {@code topic} that carry the connector's row identity ({@code ch.id}): a record of the
     * connector whose epoch can't be read counts as {@link Long#MAX_VALUE}. Empty when the topic
     * doesn't exist or holds no such record at its end.
     *
     * @throws RuntimeException when the topic can't be read
     */
    OptionalLong latestEpoch(String topic);
}
