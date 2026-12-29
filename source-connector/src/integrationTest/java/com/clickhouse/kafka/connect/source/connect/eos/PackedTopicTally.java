package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * A topic's committed records as packed row identities, read as they arrive: each {@link #update}
 * reads what was committed since the last one, as a downstream {@code read_committed} consumer
 * would. The consumer reconnects by itself after a broker restart.
 */
final class PackedTopicTally implements AutoCloseable {

    private static final int MAX_POLL_RECORDS = 50_000;
    private static final Duration POLL = Duration.ofSeconds(1);

    private final PackedRowIdentities codec;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final List<TopicPartition> partitions;
    private final PackedRowIdentities.LongList identities = new PackedRowIdentities.LongList();

    PackedTopicTally(PackedRowIdentities codec, String bootstrap, String topic) {
        this.codec = codec;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MAX_POLL_RECORDS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        consumer = new KafkaConsumer<>(props);
        partitions =
                consumer.partitionsFor(topic, Duration.ofSeconds(30)).stream()
                        .map(p -> new TopicPartition(topic, p.partition()))
                        .collect(Collectors.toList());
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
    }

    /** Reads up to the records committed now; returns how many records were read in all. */
    long update() {
        try {
            readToEnd();
        } catch (TimeoutException e) {
            // the broker is restarting: the next update reads on from here
        }
        return identities.size();
    }

    private void readToEnd() {
        Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
        while (!reached(end)) {
            for (ConsumerRecord<byte[], byte[]> record : consumer.poll(POLL)) {
                Header id = record.headers().lastHeader(RecordBuilder.ID_HEADER);
                if (id == null) {
                    throw new AssertionError(
                            "a record without "
                                    + RecordBuilder.ID_HEADER
                                    + " at "
                                    + record.offset());
                }
                identities.add(codec.pack(new String(id.value(), StandardCharsets.UTF_8)));
            }
        }
    }

    private boolean reached(Map<TopicPartition, Long> end) {
        for (Map.Entry<TopicPartition, Long> e : end.entrySet()) {
            if (consumer.position(e.getKey()) < e.getValue()) {
                return false;
            }
        }
        return true;
    }

    /** Every identity read so far, as often as it was committed. */
    long[] identities() {
        return identities.toArray();
    }

    @Override
    public void close() {
        consumer.close();
    }
}
