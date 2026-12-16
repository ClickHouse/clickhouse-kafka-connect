package com.clickhouse.kafka.connect.source.connect.eos;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Compares a topic with its table by row identity ({@code ch.id}): every row once, nothing else.
 * Reads only committed transactions, as a downstream consumer would.
 */
final class RowIdentityChecker {

    /** What a topic holds against its table. */
    static final class Result {
        final Set<String> missing;
        final Set<String> duplicated;
        final Set<String> extra;
        final long records;

        Result(Set<String> missing, Set<String> duplicated, Set<String> extra, long records) {
            this.missing = missing;
            this.duplicated = duplicated;
            this.extra = extra;
            this.records = records;
        }

        boolean exact() {
            return missing.isEmpty() && duplicated.isEmpty() && extra.isEmpty();
        }

        @Override
        public String toString() {
            return records
                    + " records; missing "
                    + sample(missing)
                    + ", duplicated "
                    + sample(duplicated)
                    + ", extra "
                    + sample(extra);
        }

        private static String sample(Set<String> ids) {
            return ids.size() + (ids.isEmpty() ? "" : " e.g. " + ids.iterator().next());
        }
    }

    private RowIdentityChecker() {}

    static Set<String> tableIdentities(ClickHouseConnection clickhouse, String table) {
        return clickhouse
                .query(
                        "SELECT concat(_partition_id, ':', toString(_block_number), ':',"
                                + " toString(_block_offset)) AS id FROM "
                                + table,
                        Map.of())
                .stream()
                .map(r -> r.getString("id"))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /** Every committed record's identity, counted. */
    static Map<String, Integer> topicIdentities(String bootstrap, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        Map<String, Integer> counts = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions =
                    consumer.partitionsFor(topic, Duration.ofSeconds(30)).stream()
                            .map(p -> new TopicPartition(topic, p.partition()))
                            .collect(Collectors.toList());
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            while (!reached(consumer, end)) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    Header id = record.headers().lastHeader("ch.id");
                    String identity =
                            id == null
                                    ? "<no ch.id>"
                                    : new String(id.value(), StandardCharsets.UTF_8);
                    counts.merge(identity, 1, Integer::sum);
                }
            }
        }
        return counts;
    }

    /**
     * A topic's committed records, counted by identity as they arrive: each {@link #update} reads
     * only what was committed since the last one.
     */
    static final class TopicTally implements AutoCloseable {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final List<TopicPartition> partitions;
        private final Map<String, Integer> counts = new HashMap<>();
        private long records;

        TopicTally(String bootstrap, String topic) {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10_000);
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
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            while (!reached(consumer, end)) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    Header id = record.headers().lastHeader("ch.id");
                    String identity =
                            id == null
                                    ? "<no ch.id>"
                                    : new String(id.value(), StandardCharsets.UTF_8);
                    counts.merge(identity, 1, Integer::sum);
                    records++;
                }
            }
            return records;
        }

        Map<String, Integer> counts() {
            return counts;
        }

        @Override
        public void close() {
            consumer.close();
        }
    }

    private static boolean reached(
            KafkaConsumer<byte[], byte[]> consumer, Map<TopicPartition, Long> end) {
        for (Map.Entry<TopicPartition, Long> e : end.entrySet()) {
            if (consumer.position(e.getKey()) < e.getValue()) {
                return false;
            }
        }
        return true;
    }

    static Result compare(Set<String> table, Map<String, Integer> topic) {
        Set<String> missing = new TreeSet<>(table);
        missing.removeAll(topic.keySet());
        Set<String> duplicated = new TreeSet<>();
        Set<String> extra = new TreeSet<>();
        long records = 0;
        for (Map.Entry<String, Integer> e : topic.entrySet()) {
            records += e.getValue();
            if (e.getValue() > 1) {
                duplicated.add(e.getKey());
            }
            if (!table.contains(e.getKey())) {
                extra.add(e.getKey());
            }
        }
        return new Result(missing, duplicated, extra, records);
    }
}
