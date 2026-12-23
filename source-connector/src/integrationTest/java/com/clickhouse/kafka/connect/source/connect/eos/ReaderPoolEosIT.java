package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Gate G-E for the reader pool: G-D's scenarios through a Connect worker in exactly-once mode with
 * {@code reader.threads=4}, so every task reads four units at once while it commits them one at a
 * time. A snapshot with inserts and merges going on through {@code tasks.max} 1 → 4 → 2 and a
 * worker restart; a sweep of several plans whose carrier goes first; inserts larger than W among
 * small ones. Every row arrives exactly once.
 */
class ReaderPoolEosIT {

    private static final String TABLE_SETTINGS =
            " SETTINGS index_granularity = 128, enable_block_number_column = 1,"
                    + " enable_block_offset_column = 1";
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration PROGRESS_TIMEOUT = Duration.ofMinutes(5);
    private static final String READERS = "4";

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

    // granules of 128 rows, so tiles stay under W = 1,000 rows
    private static String table(String database, String partitionBy) {
        clickhouse.execute("CREATE DATABASE " + database);
        String table = database + ".orders";
        clickhouse.execute(
                "CREATE TABLE "
                        + table
                        + " (id UInt64, tenant UInt32, note String)"
                        + " ENGINE = MergeTree"
                        + partitionBy
                        + " ORDER BY (tenant, id)"
                        + TABLE_SETTINGS);
        return table;
    }

    private static void insert(String table, long from, long rows) {
        clickhouse.execute(
                "INSERT INTO "
                        + table
                        + " SELECT number, number % 7, toString(number) FROM numbers("
                        + from
                        + ", "
                        + rows
                        + ")");
    }

    private static void configure(String name, String database, String mode, int tasks) {
        Map<String, String> props = stack.connectorProps(database, "orders");
        props.put("topic", name);
        props.put("mode", mode);
        props.put("tasks.max", Integer.toString(tasks));
        props.put("reader.threads", READERS);
        props.put("max.rows.per.transaction", "1000");
        props.put("poll.interval.ms", "100");
        props.put("catchup.check.interval.ms", "1000");
        stack.put("/connectors/" + name + "/config", props);
    }

    private static RowIdentityChecker.TopicTally tally(String topic) {
        ConnectStack.await(PROGRESS_TIMEOUT, () -> topicExists(topic), "topic " + topic);
        return new RowIdentityChecker.TopicTally(stack.kafka.getBootstrapServers(), topic);
    }

    private static boolean topicExists(String topic) {
        try (org.apache.kafka.clients.consumer.KafkaConsumer<byte[], byte[]> consumer =
                new org.apache.kafka.clients.consumer.KafkaConsumer<>(consumerProps())) {
            return consumer.listTopics(Duration.ofSeconds(10)).containsKey(topic);
        }
    }

    private static java.util.Properties consumerProps() {
        java.util.Properties props = new java.util.Properties();
        props.put("bootstrap.servers", stack.kafka.getBootstrapServers());
        props.put("isolation.level", "read_committed");
        props.put(
                "key.deserializer",
                org.apache.kafka.common.serialization.ByteArrayDeserializer.class);
        props.put(
                "value.deserializer",
                org.apache.kafka.common.serialization.ByteArrayDeserializer.class);
        return props;
    }

    // a failed task would only show as a timeout; it fails the test at once instead
    private static void requireNoFailedTask(String name) {
        JsonNode status;
        try {
            status = stack.get("/connectors/" + name + "/status");
        } catch (AssertionError e) {
            if (e.getMessage().contains("404")) {
                return; // not started yet, or restarting
            }
            throw e;
        }
        for (JsonNode task : status.path("tasks")) {
            if ("FAILED".equals(task.path("state").asText())) {
                throw new AssertionError("task failed: " + task.path("trace").asText());
            }
        }
    }

    private static void awaitRecords(String name, RowIdentityChecker.TopicTally tally, long n) {
        ConnectStack.await(
                PROGRESS_TIMEOUT,
                () -> {
                    requireNoFailedTask(name);
                    return tally.update() >= n;
                },
                n + " records");
    }

    private static void awaitExactCopy(
            String name, String table, RowIdentityChecker.TopicTally tally) {
        Set<String> rows = RowIdentityChecker.tableIdentities(clickhouse, table);
        RowIdentityChecker.Result[] last = new RowIdentityChecker.Result[1];
        ConnectStack.await(
                COPY_TIMEOUT,
                () -> {
                    requireNoFailedTask(name);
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
                "G-E readers=%s %s: %.1f s%n",
                READERS, scenario, (System.nanoTime() - started) / 1_000_000_000.0);
    }

    /** Inserts in the background, one block every {@code everyMs}. */
    private static final class Inserter {
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicLong next;
        private final Thread thread;

        Inserter(String table, long from, long rowsPerInsert, long step, long everyMs) {
            next = new AtomicLong(from);
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    insert(table, next.getAndAdd(step), rowsPerInsert);
                                    sleep(everyMs);
                                }
                            },
                            "inserter");
            thread.start();
        }

        void stop() {
            running.set(false);
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    // fresh parts, merged-away blocks and tiles read four at a time; merges run all along
    @Test
    void aSnapshotAndInsertsThroughTasksMaxOneFourTwoAndARestartArriveOnce() {
        long started = System.nanoTime();
        String name = "pool-inc";
        String table = table("pool_inc", " PARTITION BY intDiv(id, 100000)");
        insert(table, 0, 400_000);
        String mode = "snapshot_then_incremental";
        configure(name, "pool_inc", mode, 1);
        Inserter inserter = new Inserter(table, 10_000_000L, 300, 1_000, 50);
        try (RowIdentityChecker.TopicTally tally = tally(name)) {
            awaitRecords(name, tally, 50_000);
            configure(name, "pool_inc", mode, 4);
            awaitRecords(name, tally, 250_000);
            stack.restartWorker();
            awaitRecords(name, tally, 350_000);
            configure(name, "pool_inc", mode, 2);
            sleep(5_000);
            inserter.stop();
            awaitExactCopy(name, table, tally);
        } finally {
            inserter.stop();
        }
        timed("snapshot 400k + inserts, 1 -> 4 -> restart -> 2", started);
    }

    // 2.1M rows in one partition at W = 1,000: more than 2,048 tiles, so two plans in one sweep;
    // its carrier tile is read alone, the others four at a time
    @Test
    void aSweepOfSeveralPlansThroughReconfigurationsAndARestartArrivesOnce() {
        long started = System.nanoTime();
        String name = "pool-plans";
        String table = table("pool_plans", "");
        for (int i = 0; i < 3; i++) {
            insert(table, i * 700_000L, 700_000);
        }
        configure(name, "pool_plans", "snapshot", 1);
        try (RowIdentityChecker.TopicTally tally = tally(name)) {
            awaitRecords(name, tally, 100_000);
            configure(name, "pool_plans", "snapshot", 4);
            awaitRecords(name, tally, 700_000);
            stack.restartWorker();
            awaitRecords(name, tally, 1_000_000);
            configure(name, "pool_plans", "snapshot", 2);
            awaitExactCopy(name, table, tally);
        }
        timed("one partition 2.1M rows, two plans, 1 -> 4 -> restart -> 2", started);
    }

    // a block above W is read alone, one transaction, while small blocks around it go four at once
    @Test
    void insertsLargerThanWAmongSmallOnesArriveOnce() {
        long started = System.nanoTime();
        String name = "pool-huge";
        String table = table("pool_huge", "");
        configure(name, "pool_huge", "snapshot_then_incremental", 2);
        Inserter inserter = new Inserter(table, 1_000_000L, 200, 1_000, 30);
        try {
            for (int i = 0; i < 4; i++) {
                sleep(1_000);
                insert(table, 50_000_000L + i * 100_000L, 25_000);
            }
            stack.restartWorker();
            for (int i = 4; i < 6; i++) {
                sleep(1_000);
                insert(table, 50_000_000L + i * 100_000L, 25_000);
            }
            sleep(3_000);
        } finally {
            inserter.stop();
        }
        try (RowIdentityChecker.TopicTally tally = tally(name)) {
            awaitExactCopy(name, table, tally);
        }
        timed("inserts of 200 and of 25,000 rows at W = 1,000, restart", started);
    }

    // the connector's committed offsets, as Connect lists them
    private static JsonNode offsets(String name) {
        return stack.get("/connectors/" + name + "/offsets").path("offsets");
    }

    // One insert of 600,000 rows at W = 1,000: about 670 key slices, read four at a time. Every
    // task restarts mid-slices, then the block merges mid-slices; the rest come from the holding
    // part, and every row arrives once.
    @Test
    void aHugeInsertInKeySlicesSurvivesATaskRestartAndAMergeMidSlices() {
        long started = System.nanoTime();
        long huge = 600_000;
        String name = "pool-slices";
        String table = table("pool_slices", "");
        insert(table, 0, 1_000);
        configure(name, "pool_slices", "snapshot_then_incremental", 2);
        try (RowIdentityChecker.TopicTally tally = tally(name)) {
            awaitRecords(name, tally, 1_000);
            // the huge part must stay fresh until the merge below
            clickhouse.execute("SYSTEM STOP MERGES " + table);
            insert(table, 10_000_000L, huge);
            long total = 1_000 + huge + 1_000;
            awaitRecords(name, tally, 1_000 + 50_000);
            long atRestart = tally.update();
            stack.post("/connectors/" + name + "/restart?includeTasks=true&onlyFailed=false");
            awaitRecords(name, tally, atRestart + 150_000);
            long atMerge = tally.update();
            insert(table, 20_000_000L, 1_000);
            clickhouse.execute("SYSTEM START MERGES " + table);
            clickhouse.execute("OPTIMIZE TABLE " + table + " FINAL");
            awaitExactCopy(name, table, tally);
            System.out.printf(
                    "G-E slices: restart at %d records, merge at %d, of %d rows%n",
                    atRestart, atMerge, total);
            assertTrue(atMerge < total, "the merge came after the last slice: " + atMerge);
        }
        long sliceEntries = 0;
        for (JsonNode entry : offsets(name)) {
            if (entry.path("partition").has("sl")) {
                sliceEntries++;
            }
        }
        System.out.println("G-E slices: " + sliceEntries + " key slices committed");
        assertTrue(sliceEntries > 100, "the huge insert wasn't read in key slices");
        timed(
                "one insert of 600,000 rows at W = 1,000, task restart and merge mid-slices",
                started);
    }
}
