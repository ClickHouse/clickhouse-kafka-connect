package com.clickhouse.kafka.connect.source.connect.eos;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * A connector's latest committed offsets, read from the worker's offsets topic itself: on cp 7.9.11
 * {@code GET /connectors/<n>/offsets} lists an exactly-once connector's keys with {@code null}
 * values, so the REST API can't show what a slot entry holds.
 */
final class OffsetsTopic {

    private static final String TOPIC = ConnectStack.OFFSETS_TOPIC;

    private static final ObjectMapper JSON = new ObjectMapper();

    private OffsetsTopic() {}

    /** Source partition → its latest offset, for one connector; a tombstone removes the key. */
    static Map<JsonNode, JsonNode> latest(String bootstrap, String connector) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        Map<JsonNode, JsonNode> latest = new LinkedHashMap<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions =
                    consumer.partitionsFor(TOPIC, Duration.ofSeconds(30)).stream()
                            .map(p -> new TopicPartition(TOPIC, p.partition()))
                            .collect(Collectors.toList());
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    // the key is ["<connector>", {source partition}]
                    JsonNode key = read(record.key());
                    if (key == null || !connector.equals(key.path(0).asText())) {
                        continue;
                    }
                    if (record.value() == null) {
                        latest.remove(key.get(1));
                    } else {
                        latest.put(key.get(1), read(record.value()));
                    }
                }
            }
        }
        return latest;
    }

    private static JsonNode read(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            return JSON.readTree(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
