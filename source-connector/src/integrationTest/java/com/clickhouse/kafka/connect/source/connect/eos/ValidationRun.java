package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * One validation scenario: a table in its own database, a connector and topic of the same name, the
 * topic read as it fills, and the final exact-copy check by packed row identity. Each result goes
 * to stdout and to {@code build/validation/results.tsv} with its duration and counts.
 */
final class ValidationRun implements AutoCloseable {

    static final String TABLE = "orders";

    /** The default reader pool is 2; the matrix runs with more, as the gate asks. */
    static final String READER_THREADS = "4";

    private static final Duration PROGRESS_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(30);
    private static final Duration SETTLE = Duration.ofSeconds(5);
    private static final Path RESULTS = Path.of("build", "validation", "results.tsv");
    private static final String FAILED = "FAILED";
    private static final String STOPPED = "STOPPED";

    private final ConnectStack stack;
    private final ClickHouseConnection clickhouse;
    private final String name;
    private final String table;
    private final long started = System.nanoTime();
    private final PackedRowIdentities codec = new PackedRowIdentities();
    private final Map<String, String> settings = new HashMap<>();
    private PackedTopicTally tally;
    private boolean exact;

    /**
     * Creates the table {@code <name>.orders (id UInt64, tenant UInt32, note String)}, ordered by
     * {@code (tenant, id)}, with the block columns the connector needs.
     */
    ValidationRun(
            ConnectStack stack, ClickHouseConnection clickhouse, String name, String partitionBy) {
        this.stack = stack;
        this.clickhouse = clickhouse;
        this.name = name;
        this.table = name + "." + TABLE;
        clickhouse.execute("CREATE DATABASE " + name);
        clickhouse.execute(
                "CREATE TABLE "
                        + table
                        + " (id UInt64, tenant UInt32, note String) ENGINE = MergeTree"
                        + partitionBy
                        + " ORDER BY (tenant, id) SETTINGS enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
    }

    String table() {
        return table;
    }

    String name() {
        return name;
    }

    /** One INSERT of {@code rows} rows from id {@code from}; at most {@code blockRows} a block. */
    void insert(long from, long rows, long blockRows) {
        clickhouse.execute(
                "INSERT INTO "
                        + table
                        + " SELECT number, number % 7, toString(number) FROM numbers("
                        + from
                        + ", "
                        + rows
                        + ") SETTINGS max_block_size = "
                        + blockRows
                        + ", max_insert_block_size = "
                        + blockRows
                        + ", min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0");
    }

    /** Creates or updates the connector: the scenario's settings plus {@code changes}. */
    void configure(Map<String, String> changes) {
        if (settings.isEmpty()) {
            settings.putAll(stack.connectorProps(name, TABLE));
            settings.put("topic", name);
            settings.put("mode", "snapshot_then_incremental");
            settings.put("reader.threads", READER_THREADS);
            settings.put("poll.interval.ms", "100");
            settings.put("catchup.check.interval.ms", "1000");
        }
        settings.putAll(changes);
        stack.put("/connectors/" + name + "/config", settings);
    }

    /** Waits until at least {@code n} records are committed; returns how many are. */
    long awaitRecords(long n) {
        long[] read = new long[1];
        ConnectStack.await(
                PROGRESS_TIMEOUT,
                () -> {
                    requireNoFailedTask();
                    read[0] = tally().update();
                    return read[0] >= n;
                },
                n + " records in " + name);
        return read[0];
    }

    /** Records committed so far. */
    long records() {
        return tally().update();
    }

    private PackedTopicTally tally() {
        if (tally == null) {
            ConnectStack.await(PROGRESS_TIMEOUT, this::topicExists, "topic " + name);
            tally = new PackedTopicTally(codec, stack.kafka.getBootstrapServers(), name);
        }
        return tally;
    }

    private boolean topicExists() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            return consumer.listTopics(Duration.ofSeconds(10)).containsKey(name);
        } catch (org.apache.kafka.common.KafkaException e) {
            return false; // the broker is restarting
        }
    }

    /** A failed task would only show as a timeout; it fails the scenario at once instead. */
    void requireNoFailedTask() {
        failure()
                .ifPresent(
                        trace -> {
                            throw new AssertionError(trace);
                        });
    }

    /** The first failure trace of the connector or one of its tasks, if one has failed. */
    Optional<String> failure() {
        JsonNode status;
        try {
            status = stack.get("/connectors/" + name + "/status");
        } catch (AssertionError | UncheckedIOException e) {
            return Optional.empty(); // not started yet, restarting, or the worker is down
        }
        if (FAILED.equals(status.path("connector").path("state").asText())) {
            return Optional.of(
                    "connector failed: " + status.path("connector").path("trace").asText());
        }
        for (JsonNode task : status.path("tasks")) {
            if (FAILED.equals(task.path("state").asText())) {
                return Optional.of(
                        "task "
                                + task.path("id").asText()
                                + " failed: "
                                + task.path("trace").asText());
            }
        }
        return Optional.empty();
    }

    /** Stops the connector (Connect's STOPPED state: no tasks, offsets kept) and waits for it. */
    void stop() {
        stack.put("/connectors/" + name + "/stop", Map.of());
        ConnectStack.await(
                PROGRESS_TIMEOUT, () -> STOPPED.equals(connectorState()), name + " stopped");
    }

    void resume() {
        stack.put("/connectors/" + name + "/resume", Map.of());
    }

    private String connectorState() {
        return stack.get("/connectors/" + name + "/status")
                .path("connector")
                .path("state")
                .asText();
    }

    /**
     * Waits until no row of the table is missing, lets anything still in flight land, and asserts
     * the topic holds every row exactly once. Returns the comparison, also recorded.
     */
    PackedRowIdentities.Result awaitExactCopy(String scenario) {
        long[] rows = codec.table(clickhouse, table);
        PackedRowIdentities.Result[] last = new PackedRowIdentities.Result[1];
        ConnectStack.await(
                COPY_TIMEOUT,
                () -> {
                    requireNoFailedTask();
                    if (tally().update() < rows.length) {
                        return false;
                    }
                    last[0] = codec.compare(rows, tally().identities());
                    return last[0].missing.count() == 0;
                },
                "the copy of " + table + " (" + rows.length + " rows)");
        // anything still in flight would show as a duplicate or an extra row
        ConnectStack.sleep(SETTLE);
        tally().update();
        requireNoFailedTask();
        last[0] = codec.compare(rows, tally().identities());
        record(scenario, rows.length, last[0]);
        assertTrue(last[0].exact(), scenario + ": " + last[0]);
        exact = true;
        return last[0];
    }

    private void record(String scenario, long tableRows, PackedRowIdentities.Result result) {
        double seconds = (System.nanoTime() - started) / 1e9;
        String line =
                String.join(
                        "\t",
                        scenario,
                        Long.toString(tableRows),
                        Long.toString(result.records),
                        Long.toString(result.missing.count()),
                        Long.toString(result.duplicated.count()),
                        Long.toString(result.extra.count()),
                        String.format("%.1f", seconds));
        System.out.println("VALIDATION " + line + "  (" + result + ")");
        try {
            Files.createDirectories(RESULTS.getParent());
            Files.writeString(
                    RESULTS,
                    line + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Prints a note on the scenario's progress, e.g. where a fault landed. */
    void note(String what) {
        System.out.printf(
                "VALIDATION %s @%.1f s: %s%n", name, (System.nanoTime() - started) / 1e9, what);
    }

    /**
     * Deletes the connector; after an exact copy also its topic and database, which a failed run
     * keeps for a post-mortem.
     */
    @Override
    public void close() {
        if (tally != null) {
            tally.close();
        }
        try {
            stack.delete("/connectors/" + name);
        } catch (AssertionError e) {
            // never created, or already gone
        }
        if (exact) {
            stack.deleteTopic(name);
            clickhouse.execute("DROP DATABASE IF EXISTS " + name);
        }
    }
}
