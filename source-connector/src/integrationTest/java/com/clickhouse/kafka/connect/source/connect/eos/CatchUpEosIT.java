package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Catch-up rounds through a Connect worker in exactly-once mode: a backlog left by a stopped
 * connector is read as a round when it starts again, and a backlog that builds up while the slots
 * deliver is read as a round planned in the middle of their work (the race the tasks' check after
 * fencing resolves). Every row arrives exactly once.
 */
class CatchUpEosIT {

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(12);
    private static final Duration STATE_TIMEOUT = Duration.ofMinutes(2);
    private static final Pattern ROUND = Pattern.compile("catch-up round (\\d+) reads blocks");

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

    private static String table(String database) {
        clickhouse.execute("CREATE DATABASE " + database);
        String table = database + ".orders";
        clickhouse.execute(
                "CREATE TABLE "
                        + table
                        + " (id UInt64, tenant UInt32, note String)"
                        + " ENGINE = MergeTree ORDER BY (tenant, id)"
                        + BLOCK_SETTINGS);
        return table;
    }

    // one statement, one block (and fresh part) per `blockRows` rows
    private static void insert(String table, long from, long rows, long blockRows) {
        clickhouse.execute(
                "INSERT INTO "
                        + table
                        + " SELECT number, number % 7, toString(number) FROM numbers("
                        + from
                        + ", "
                        + rows
                        + ") SETTINGS max_block_size = "
                        + blockRows
                        + ", min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0");
    }

    private static void configure(String name, String database, Map<String, String> extra) {
        Map<String, String> props = stack.connectorProps(database, "orders");
        props.put("topic", name);
        props.put("mode", "snapshot_then_incremental");
        props.put("tasks.max", "4");
        props.put("poll.interval.ms", "100");
        props.putAll(extra);
        stack.put("/connectors/" + name + "/config", props);
    }

    private static void awaitState(String name, String state) {
        ConnectStack.await(
                STATE_TIMEOUT,
                () ->
                        state.equals(
                                stack.get("/connectors/" + name + "/status")
                                        .path("connector")
                                        .path("state")
                                        .asText()),
                name + " " + state);
    }

    private static RowIdentityChecker.TopicTally tally(String topic) {
        ConnectStack.await(STATE_TIMEOUT, () -> topicExists(topic), "topic " + topic);
        return new RowIdentityChecker.TopicTally(stack.kafka.getBootstrapServers(), topic);
    }

    private static boolean topicExists(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            return consumer.listTopics(Duration.ofSeconds(10)).containsKey(topic);
        }
    }

    private static void awaitExactCopy(String table, RowIdentityChecker.TopicTally tally) {
        Set<String> rows = RowIdentityChecker.tableIdentities(clickhouse, table);
        RowIdentityChecker.Result[] last = new RowIdentityChecker.Result[1];
        ConnectStack.await(
                COPY_TIMEOUT,
                () -> {
                    tally.update();
                    last[0] = RowIdentityChecker.compare(rows, tally.counts());
                    return last[0].missing.isEmpty();
                },
                "the copy of " + table);
        // anything still in flight would show as a duplicate or an extra row
        sleep(3_000);
        tally.update();
        last[0] = RowIdentityChecker.compare(rows, tally.counts());
        assertTrue(last[0].exact(), last[0].toString());
        System.out.println(table + ": " + last[0]);
    }

    private static int rounds(String logs) {
        Matcher matcher = ROUND.matcher(logs);
        int rounds = 0;
        while (matcher.find()) {
            rounds++;
        }
        return rounds;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void timed(String scenario, long started) {
        System.out.printf(
                "catch-up %s: %.1f s%n", scenario, (System.nanoTime() - started) / 1_000_000_000.0);
    }

    // the default thresholds: 104 blocks and 5.2M rows are a large backlog
    @Test
    void aBacklogLeftByAStoppedConnectorIsReadAsARoundExactlyOnce() {
        long started = System.nanoTime();
        String table = table("catchup_outage");
        insert(table, 0, 100_000, 100_000);
        configure("catchup-outage", "catchup_outage", Map.of());
        try (RowIdentityChecker.TopicTally tally = tally("catchup-outage")) {
            awaitExactCopy(table, tally);
            stack.put("/connectors/catchup-outage/stop", Map.of());
            awaitState("catchup-outage", "STOPPED");
            String logsBefore = stack.connect.getLogs();
            insert(table, 1_000_000, 5_200_000, 50_000);
            stack.put("/connectors/catchup-outage/resume", Map.of());
            awaitExactCopy(table, tally);
            String logs = stack.connect.getLogs().substring(logsBefore.length());
            writeLog("catchup-outage-worker.log", logs);
            assertTrue(rounds(logs) >= 1, "no catch-up round was planned");
        }
        timed("outage, 5.3M rows", started);
    }

    // lowered thresholds (200,000 rows, 5 s apart), so a round is due within a second or two
    // while the slots are still reading the burst's fresh parts
    @Test
    void aRoundPlannedWhileTheSlotsDeliverItsBlocksStillDeliversOnce() {
        long started = System.nanoTime();
        String table = table("catchup_race");
        insert(table, 0, 100_000, 100_000);
        configure(
                "catchup-race",
                "catchup_race",
                Map.of(
                        "max.rows.per.transaction", "10000",
                        "catchup.round.min.rows", "200000",
                        "catchup.min.interval.ms", "5000",
                        "catchup.check.interval.ms", "1000"));
        try (RowIdentityChecker.TopicTally tally = tally("catchup-race")) {
            awaitExactCopy(table, tally);
            String logsBefore = stack.connect.getLogs();
            for (int burst = 0; burst < 3; burst++) {
                insert(table, 1_000_000L + burst * 1_000_000L, 1_000_000, 5_000);
                sleep(4_000);
            }
            awaitExactCopy(table, tally);
            String logs = stack.connect.getLogs().substring(logsBefore.length());
            writeLog("catchup-race-worker.log", logs);
            assertTrue(rounds(logs) >= 1, "no catch-up round was planned");
            System.out.println(
                    "catch-up race: "
                            + rounds(logs)
                            + " rounds planned, "
                            + count(logs, "is dropped and its blocks go back to their slots")
                            + " given back to the slots, "
                            + count(logs, "so it sends nothing until the connector plans again")
                            + " stale task starts");
        }
        timed("race, 3.1M rows", started);
    }

    private static int count(String text, String what) {
        Matcher matcher = Pattern.compile(Pattern.quote(what)).matcher(text);
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        return count;
    }

    private static void writeLog(String name, String logs) {
        try {
            Files.writeString(Path.of("build", name), logs);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
