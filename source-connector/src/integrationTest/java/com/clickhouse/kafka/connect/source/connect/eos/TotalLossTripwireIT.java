package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The total-loss tripwire in a Connect worker: a connector that starts without offsets over a topic
 * that holds its epoch's records stops at start; a re-send on purpose (epoch raised) goes through.
 */
class TotalLossTripwireIT {

    private static final String TOPIC = "eos-tripwire";
    private static final long ROWS = 20_000;
    private static final Duration TIMEOUT = Duration.ofMinutes(4);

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

    private static Map<String, String> props(long epoch) {
        Map<String, String> props = stack.connectorProps("eos_trip", "orders");
        props.put("topic", TOPIC);
        props.put("mode", "snapshot");
        props.put("tasks.max", "1");
        props.put("max.rows.per.transaction", "1000");
        props.put(SourceConfig.EPOCH, Long.toString(epoch));
        props.put(SourceConfig.TRIPWIRE_BOOTSTRAP_SERVERS, "kafka:19092");
        return props;
    }

    private static Map<String, Integer> topic() {
        return RowIdentityChecker.topicIdentities(stack.kafka.getBootstrapServers(), TOPIC);
    }

    private static void awaitEveryRow(int times) {
        Set<String> rows = RowIdentityChecker.tableIdentities(clickhouse, "eos_trip.orders");
        ConnectStack.await(
                TIMEOUT,
                () -> {
                    Map<String, Integer> sent = topic();
                    return rows.stream().allMatch(id -> sent.getOrDefault(id, 0) >= times);
                },
                "every row sent " + times + " time(s)");
    }

    private static JsonNode connector(String name) {
        return stack.get("/connectors/" + name + "/status").path("connector");
    }

    // empty until the worker has a status for the connector
    private static String state(String name) {
        try {
            return connector(name).path("state").asText();
        } catch (AssertionError notYet) {
            return "";
        }
    }

    // a connector under a new name has no offsets: its offsets live under its name
    @Test
    void aConnectorThatLostItsOffsetsStopsAndARaisedEpochSendsAgain() {
        clickhouse.execute("CREATE DATABASE eos_trip");
        clickhouse.execute(
                "CREATE TABLE eos_trip.orders (id UInt64, note String) ENGINE = MergeTree"
                        + " ORDER BY id SETTINGS enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        for (long from = 0; from < ROWS; from += ROWS / 2) {
            clickhouse.execute(
                    "INSERT INTO eos_trip.orders SELECT number, toString(number) FROM numbers("
                            + from
                            + ", "
                            + ROWS / 2
                            + ")");
        }
        stack.put("/connectors/eos-trip-a/config", props(0));
        awaitEveryRow(1);
        stack.delete("/connectors/eos-trip-a");

        stack.put("/connectors/eos-trip-b/config", props(0));
        ConnectStack.await(TIMEOUT, () -> "FAILED".equals(state("eos-trip-b")), "the tripwire");
        String trace = connector("eos-trip-b").path("trace").asText();
        assertTrue(trace.contains("[IDENTITY]") && trace.contains("offsets were lost"), trace);
        assertEquals(ROWS, topic().values().stream().mapToLong(Integer::longValue).sum());

        // a re-send on purpose raises the epoch
        stack.put("/connectors/eos-trip-b/config", props(1));
        awaitEveryRow(2);
        assertEquals("RUNNING", connector("eos-trip-b").path("state").asText());
    }
}
