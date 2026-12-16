package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.model.PublishedRecords;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Reads the last committed records of each partition of a topic ({@code read_committed}), with a
 * consumer of the {@code tripwire.kafka.*} settings that joins no group and commits nothing.
 */
final class KafkaPublishedRecords implements PublishedRecords {

    /** Offsets read back per partition: a unit's records and its commit marker. */
    static final int TAIL = 64;

    static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POLL = Duration.ofMillis(500);
    private static final String CLIENT_ID = "clickhouse-kafka-connect-source-tripwire";

    private final Map<String, Object> consumer;

    private KafkaPublishedRecords(Map<String, Object> consumer) {
        this.consumer = consumer;
    }

    /** Empty when the tripwire is off. */
    static Optional<PublishedRecords> of(SourceConfig config) {
        return config.tripwireConsumer().map(KafkaPublishedRecords::new);
    }

    @Override
    public OptionalLong latestEpoch(String topic) {
        Map<String, Object> props = new HashMap<>(consumer);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        props.putIfAbsent(ConsumerConfig.CLIENT_ID_CONFIG, CLIENT_ID);
        try (KafkaConsumer<byte[], byte[]> reader =
                new KafkaConsumer<>(
                        props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            List<PartitionInfo> infos = reader.partitionsFor(topic, TIMEOUT);
            if (infos == null || infos.isEmpty()) {
                return OptionalLong.empty();
            }
            List<TopicPartition> partitions =
                    infos.stream()
                            .map(i -> new TopicPartition(i.topic(), i.partition()))
                            .collect(Collectors.toList());
            return latestEpoch(reader, partitions);
        }
    }

    private static OptionalLong latestEpoch(
            KafkaConsumer<byte[], byte[]> reader, List<TopicPartition> partitions) {
        Map<TopicPartition, Long> end = reader.endOffsets(partitions, TIMEOUT);
        Map<TopicPartition, Long> begin = reader.beginningOffsets(partitions, TIMEOUT);
        reader.assign(partitions);
        for (TopicPartition partition : partitions) {
            reader.seek(partition, Math.max(begin.get(partition), end.get(partition) - TAIL));
        }
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        OptionalLong latest = OptionalLong.empty();
        while (!atEnd(reader, partitions, end)) {
            if (System.nanoTime() > deadline) {
                throw new ConnectException(
                        "the tripwire couldn't read the end of " + partitions + " in " + TIMEOUT);
            }
            for (ConsumerRecord<byte[], byte[]> record : reader.poll(POLL)) {
                OptionalLong epoch = epochOf(record);
                if (epoch.isPresent()
                        && (latest.isEmpty() || epoch.getAsLong() > latest.getAsLong())) {
                    latest = epoch;
                }
            }
        }
        return latest;
    }

    private static boolean atEnd(
            KafkaConsumer<byte[], byte[]> reader,
            List<TopicPartition> partitions,
            Map<TopicPartition, Long> end) {
        for (TopicPartition partition : partitions) {
            if (reader.position(partition, TIMEOUT) < end.get(partition)) {
                return false;
            }
        }
        return true;
    }

    // a record of the connector carries ch.id; ch.ep is written as text by the header converters
    // Connect ships, and an epoch that can't be read counts as the highest
    static OptionalLong epochOf(ConsumerRecord<byte[], byte[]> record) {
        if (record.headers().lastHeader(RecordBuilder.ID_HEADER) == null) {
            return OptionalLong.empty();
        }
        Header epoch = record.headers().lastHeader(RecordBuilder.EPOCH_HEADER);
        if (epoch == null || epoch.value() == null) {
            return OptionalLong.of(Long.MAX_VALUE);
        }
        String text = new String(epoch.value(), StandardCharsets.UTF_8).replace("\"", "").trim();
        try {
            return OptionalLong.of(Long.parseLong(text));
        } catch (NumberFormatException e) {
            return OptionalLong.of(Long.MAX_VALUE);
        }
    }
}
