package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.PublishedRecords;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

/** The tripwire's reader against a broker: the last committed records of each partition. */
class KafkaPublishedRecordsIT {

    private static ConfluentKafkaContainer kafka;

    @BeforeAll
    static void startKafka() {
        kafka =
                new ConfluentKafkaContainer(
                        DockerImageName.parse("confluentinc/cp-kafka:7.9.11")
                                .asCompatibleSubstituteFor("confluentinc/cp-kafka"));
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    private static PublishedRecords reader() {
        Map<String, String> props = new HashMap<>();
        props.put(SourceConfig.URL, "http://localhost:8123");
        props.put(SourceConfig.DATABASE, "shop");
        props.put(SourceConfig.TABLE, "orders");
        props.put(SourceConfig.TRIPWIRE_BOOTSTRAP_SERVERS, kafka.getBootstrapServers());
        return KafkaPublishedRecords.of(new SourceConfig(props)).orElseThrow();
    }

    private static void createTopic(String topic, int partitions) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(java.util.List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all()
                    .get();
        }
    }

    // one transaction of `rows` records on partition `partition`, as a task writes a unit
    private static void send(String topic, int partition, int rows, String epoch, String id) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "t-" + topic + "-" + partition);
        try (KafkaProducer<byte[], byte[]> producer =
                new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int i = 0; i < rows; i++) {
                ProducerRecord<byte[], byte[]> record =
                        new ProducerRecord<>(topic, partition, null, new byte[] {1});
                if (id != null) {
                    record.headers().add("ch.id", (id + i).getBytes(StandardCharsets.UTF_8));
                }
                if (epoch != null) {
                    record.headers().add("ch.ep", epoch.getBytes(StandardCharsets.UTF_8));
                }
                producer.send(record);
            }
            producer.commitTransaction();
        }
    }

    @Test
    void aMissingTopicHasNoRecords() {
        assertEquals(OptionalLong.empty(), reader().latestEpoch("missing"));
    }

    @Test
    void theHighestEpochAtTheEndOfAnyPartitionCounts() throws Exception {
        createTopic("orders", 3);
        send("orders", 0, 500, "0", "all:1:");
        send("orders", 1, 10, "2", "all:2:");
        assertEquals(OptionalLong.of(2), reader().latestEpoch("orders"));
    }

    @Test
    void recordsOfOtherProducersDontCount() throws Exception {
        createTopic("others", 1);
        send("others", 0, 5, "9", null);
        assertEquals(OptionalLong.empty(), reader().latestEpoch("others"));
    }

    @Test
    void anUnreadableEpochCountsAsTheHighest() throws Exception {
        createTopic("odd", 1);
        send("odd", 0, 3, "x", "all:1:");
        assertEquals(OptionalLong.of(Long.MAX_VALUE), reader().latestEpoch("odd"));
    }
}
