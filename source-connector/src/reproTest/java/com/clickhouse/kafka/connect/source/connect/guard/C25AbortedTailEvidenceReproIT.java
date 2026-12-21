package com.clickhouse.kafka.connect.source.connect.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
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

/**
 * C25 (evidence side): the tripwire reads only the last {@link KafkaPublishedRecords#TAIL} offsets
 * of each partition with {@code read_committed}, so when a task crashed mid-unit and its aborted
 * transaction left more than 63 records at the end of the topic, the committed records of the epoch
 * before them are never seen: no evidence, and a real offset loss passes the tripwire.
 *
 * <p>Scenario: one committed unit of epoch 2 (10 records), then an aborted transaction of 100
 * records of epoch 2 on the same partition, as a crash mid-unit leaves it. The tripwire's reader
 * must still report epoch 2.
 *
 * <p>Fails until C25 is fixed.
 */
class C25AbortedTailEvidenceReproIT {

    private static final String TOPIC = "orders";
    private static final String EPOCH = "2";
    private static final int COMMITTED_ROWS = 10;
    private static final int ABORTED_ROWS = 100;

    private static ConfluentKafkaContainer kafka;

    @BeforeAll
    static void startKafka() throws Exception {
        kafka =
                new ConfluentKafkaContainer(
                        DockerImageName.parse("confluentinc/cp-kafka:7.9.11")
                                .asCompatibleSubstituteFor("confluentinc/cp-kafka"));
        kafka.start();
        Properties props = new Properties();
        props.put("bootstrap.servers", kafka.getBootstrapServers());
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get();
        }
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    // one transaction of a unit's records, committed or aborted
    private static void unit(int rows, int firstOffset, boolean commit) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "task-0");
        try (KafkaProducer<byte[], byte[]> producer =
                new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int i = 0; i < rows; i++) {
                ProducerRecord<byte[], byte[]> record =
                        new ProducerRecord<>(TOPIC, 0, null, new byte[] {1});
                String id = "202610:1:" + (firstOffset + i);
                record.headers().add(RecordBuilder.ID_HEADER, id.getBytes(StandardCharsets.UTF_8));
                record.headers()
                        .add(RecordBuilder.EPOCH_HEADER, EPOCH.getBytes(StandardCharsets.UTF_8));
                producer.send(record);
            }
            producer.flush();
            if (commit) {
                producer.commitTransaction();
            } else {
                producer.abortTransaction();
            }
        }
    }

    @Test
    void committedRecordsBehindALongAbortedTailAreStillEvidence() {
        unit(COMMITTED_ROWS, 0, true);
        unit(ABORTED_ROWS, COMMITTED_ROWS, false);
        Map<String, String> props = new HashMap<>();
        props.put(SourceConfig.URL, "http://localhost:8123");
        props.put(SourceConfig.DATABASE, "shop");
        props.put(SourceConfig.TABLE, TOPIC);
        props.put(SourceConfig.TRIPWIRE_BOOTSTRAP_SERVERS, kafka.getBootstrapServers());
        OptionalLong latest =
                KafkaPublishedRecords.of(new SourceConfig(props)).orElseThrow().latestEpoch(TOPIC);
        assertEquals(
                OptionalLong.of(Long.parseLong(EPOCH)),
                latest,
                "C25: the tripwire found no record of epoch "
                        + EPOCH
                        + " because "
                        + ABORTED_ROWS
                        + " aborted records at the end of the partition hide the committed unit"
                        + " before them");
    }
}
