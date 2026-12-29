package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Gate G-B: a Connect worker in exactly-once mode copies a table to Kafka, every row once, also
 * when the task or the whole worker is restarted in the middle of the snapshot.
 */
class SnapshotEosIT {

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(4);

    private static ConnectStack stack;
    private static ClickHouseConnection clickhouse;

    @BeforeAll
    static void startStack() {
        stack = new ConnectStack();
        clickhouse = stack.clickhouseFromHost();
    }

    @AfterAll
    static void stopStack() {
        if (clickhouse != null) {
            clickhouse.close();
        }
        if (stack != null) {
            stack.close();
        }
    }

    // a table in its own database, filled by several inserts (several parts, several blocks)
    private static String table(String database, long rows, int inserts) {
        clickhouse.execute("CREATE DATABASE " + database);
        String table = database + ".orders";
        clickhouse.execute(
                "CREATE TABLE "
                        + table
                        + " (id UInt64, tenant UInt32, note String)"
                        + " ENGINE = MergeTree ORDER BY (tenant, id)"
                        + BLOCK_SETTINGS);
        long per = rows / inserts;
        for (int i = 0; i < inserts; i++) {
            clickhouse.execute(
                    "INSERT INTO "
                            + table
                            + " SELECT number, number % 7, toString(number) FROM"
                            + " numbers("
                            + i * per
                            + ", "
                            + per
                            + ")");
        }
        return table;
    }

    private static void startConnector(String name, String database, long maxRows) {
        Map<String, String> props = stack.connectorProps(database, "orders");
        props.put("topic", name);
        props.put("mode", "snapshot");
        props.put("tasks.max", "1");
        props.put("max.rows.per.transaction", Long.toString(maxRows));
        stack.put("/connectors/" + name + "/config", props);
    }

    private static RowIdentityChecker.Result awaitCopy(String table, String topic) {
        Set<String> rows = RowIdentityChecker.tableIdentities(clickhouse, table);
        RowIdentityChecker.Result[] last = new RowIdentityChecker.Result[1];
        ConnectStack.await(
                COPY_TIMEOUT,
                () -> {
                    last[0] =
                            RowIdentityChecker.compare(
                                    rows,
                                    RowIdentityChecker.topicIdentities(
                                            stack.kafka.getBootstrapServers(), topic));
                    return last[0].missing.isEmpty();
                },
                "the copy of " + table);
        return last[0];
    }

    // records plus transaction markers written so far: enough to tell the snapshot has started
    private static long written(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            if (!consumer.listTopics(Duration.ofSeconds(10)).containsKey(topic)) {
                return 0;
            }
            return consumer
                    .endOffsets(
                            consumer.partitionsFor(topic, Duration.ofSeconds(10)).stream()
                                    .map(p -> new TopicPartition(topic, p.partition()))
                                    .collect(Collectors.toList()))
                    .values()
                    .stream()
                    .mapToLong(Long::longValue)
                    .sum();
        }
    }

    @Test
    void copiesATableExactlyOnce() {
        String table = table("eos_copy", 200_000, 4);
        startConnector("eos-copy", "eos_copy", 1_000);
        RowIdentityChecker.Result result = awaitCopy(table, "eos-copy");
        assertTrue(result.exact(), result.toString());
        assertEquals(200_000, result.records);
    }

    @Test
    void aTaskRestartMidSnapshotDeliversEveryRowOnce() {
        String table = table("eos_task", 600_000, 6);
        startConnector("eos-task", "eos_task", 1_000);
        ConnectStack.await(Duration.ofMinutes(2), () -> written("eos-task") > 30_000, "progress");
        stack.post("/connectors/eos-task/tasks/0/restart");
        RowIdentityChecker.Result result = awaitCopy(table, "eos-task");
        assertTrue(result.exact(), result.toString());
    }

    @Test
    void aWorkerRestartMidSnapshotDeliversEveryRowOnce() {
        String table = table("eos_worker", 600_000, 6);
        startConnector("eos-worker", "eos_worker", 1_000);
        ConnectStack.await(Duration.ofMinutes(2), () -> written("eos-worker") > 30_000, "progress");
        stack.restartWorker();
        RowIdentityChecker.Result result = awaitCopy(table, "eos-worker");
        assertTrue(result.exact(), result.toString());
    }

    @Test
    void validateShowsTheConnectorsRefusalsThroughRest() {
        Map<String, String> props = stack.connectorProps("default", "orders");
        props.put("name", "eos-validate");
        props.put("errors.tolerance", "all");
        JsonNode result =
                stack.put(
                        "/connector-plugins/" + ConnectStack.CONNECTOR_CLASS + "/config/validate",
                        props);
        String errors = result.get("configs").toString();
        assertTrue(result.get("error_count").asInt() >= 1, result.toString());
        assertTrue(errors.contains("errors.tolerance=all can drop records silently"), errors);
        // the worker's exactly-once preflight passes: the connector declares its support
        assertTrue(!errors.contains("does not implement the API required for preflight"), errors);
    }
}
