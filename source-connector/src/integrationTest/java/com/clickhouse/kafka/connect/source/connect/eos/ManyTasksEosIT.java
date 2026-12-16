package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Gate G-D: many tasks through a Connect worker in exactly-once mode. {@code tasks.max} changes 1 →
 * 4 → 2 and the worker restarts while a snapshot or new inserts are sent; a generation whose plans
 * went stale while the old one still committed sends nothing until the connector adopts; a
 * partition large enough for several plans survives the same. Every row arrives exactly once.
 */
class ManyTasksEosIT {

    private static final String TABLE_SETTINGS =
            " SETTINGS index_granularity = 128, enable_block_number_column = 1,"
                    + " enable_block_offset_column = 1";
    private static final Duration COPY_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration PROGRESS_TIMEOUT = Duration.ofMinutes(5);
    private static final String STALE_TASK = "so it sends nothing until the connector plans again";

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

    // a new config restarts the connector: it plans again from the offsets it reads now
    private static void configure(String name, String database, String mode, int tasks) {
        Map<String, String> props = stack.connectorProps(database, "orders");
        props.put("topic", name);
        props.put("mode", mode);
        props.put("tasks.max", Integer.toString(tasks));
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
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps())) {
            return consumer.listTopics(Duration.ofSeconds(10)).containsKey(topic);
        }
    }

    private static Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return props;
    }

    private static void awaitRecords(RowIdentityChecker.TopicTally tally, long records) {
        ConnectStack.await(PROGRESS_TIMEOUT, () -> tally.update() >= records, records + " records");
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

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static int count(String text, String what) {
        Matcher matcher = Pattern.compile(Pattern.quote(what)).matcher(text);
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        return count;
    }

    private static void timed(String scenario, long started) {
        System.out.printf(
                "G-D %s: %.1f s%n", scenario, (System.nanoTime() - started) / 1_000_000_000.0);
    }

    /** Inserts in the background, one block every {@code everyMs}. */
    private static final class Inserter {
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicLong next;
        private final Thread thread;

        Inserter(String table, long from, long rowsPerInsert, long partitionWidth, long everyMs) {
            next = new AtomicLong(from);
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    insert(table, next.getAndAdd(partitionWidth), rowsPerInsert);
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

    @Test
    void aSnapshotThroughTasksMaxOneFourTwoAndAWorkerRestartArrivesOnce() {
        long started = System.nanoTime();
        String table = table("many_snap", " PARTITION BY intDiv(id, 125000)");
        for (int i = 0; i < 4; i++) {
            insert(table, i * 250_000L, 250_000);
        }
        configure("many-snap", "many_snap", "snapshot", 1);
        try (RowIdentityChecker.TopicTally tally = tally("many-snap")) {
            awaitRecords(tally, 100_000);
            configure("many-snap", "many_snap", "snapshot", 4);
            awaitRecords(tally, 400_000);
            stack.restartWorker();
            awaitRecords(tally, 600_000);
            configure("many-snap", "many_snap", "snapshot", 2);
            awaitExactCopy(table, tally);
        }
        timed("snapshot 1M rows, 1 -> 4 -> restart -> 2", started);
    }

    @Test
    void insertsThroughTasksMaxOneFourTwoAndAWorkerRestartArriveOnce() {
        long started = System.nanoTime();
        String table = table("many_inc", " PARTITION BY intDiv(id, 100000)");
        insert(table, 0, 400_000);
        String mode = "snapshot_then_incremental";
        configure("many-inc", "many_inc", mode, 1);
        Inserter inserter = new Inserter(table, 10_000_000L, 500, 1_000, 150);
        try (RowIdentityChecker.TopicTally tally = tally("many-inc")) {
            awaitRecords(tally, 50_000);
            configure("many-inc", "many_inc", mode, 4);
            awaitRecords(tally, 250_000);
            stack.restartWorker();
            awaitRecords(tally, 350_000);
            configure("many-inc", "many_inc", mode, 2);
            sleep(5_000);
            inserter.stop();
            awaitExactCopy(table, tally);
        } finally {
            inserter.stop();
        }
        timed("snapshot 400k + inserts, 1 -> 4 -> restart -> 2", started);
    }

    // The old generation still sends the snapshot, partition after partition, when the connector
    // plans again; every partition it hasn't reached got a new block meanwhile, so the new plans
    // differ from those the old generation commits before it is fenced. New partitions fill up
    // in the background, so slots also deliver blocks the new plans hold.
    @Test
    void aStalePlanAfterFencingIsAdoptedAndEveryRowArrivesOnce() throws java.io.IOException {
        long started = System.nanoTime();
        String table = table("many_stale", " PARTITION BY intDiv(id, 4000)");
        insert(table, 0, 240_000);
        String mode = "snapshot_then_incremental";
        configure("many-stale", "many_stale", mode, 1);
        String logsBefore = stack.connect.getLogs();
        int[] tasks = {2, 3, 1, 4, 2};
        Inserter inserter = new Inserter(table, 1_000_000L, 200, 1, 100);
        try (RowIdentityChecker.TopicTally tally = tally("many-stale")) {
            for (int round = 0; round < tasks.length; round++) {
                awaitRecords(tally, 20_000L * (round + 1));
                // one new block in every partition of the snapshot
                clickhouse.execute(
                        "INSERT INTO "
                                + table
                                + " SELECT number * 4000 + "
                                + round
                                + ", 0, 'late' FROM numbers(60)");
                configure("many-stale", "many_stale", mode, tasks[round]);
                sleep(8_000);
            }
            inserter.stop();
            awaitExactCopy(table, tally);
        } finally {
            inserter.stop();
        }
        String logs = stack.connect.getLogs().substring(logsBefore.length());
        java.nio.file.Files.writeString(
                java.nio.file.Path.of("build", "many-stale-worker.log"), logs);
        int staleTasks = count(logs, STALE_TASK);
        int foundByConnector =
                count(logs, " handed out (")
                        + count(logs, "were delivered by their slots after they were planned");
        System.out.printf(
                "G-D stale: %d stale task starts (%d plan mismatches, %d closed-set overlaps);"
                        + " the connector's check found %d and asked %d times to plan again%n",
                staleTasks,
                count(logs, "this task's plans differ from the committed ones"),
                count(logs, "this task's closed sets hold blocks the slots delivered"),
                foundByConnector,
                count(logs, "the tasks' plans are stale, so the connector plans again"));
        // a plan handed out that differs from what the old generation committed, seen by a task
        // after fencing or by the connector's check
        assertTrue(
                staleTasks + foundByConnector > 0,
                "no handed-out plan went stale; the scenario proved nothing");
        timed("stale plans, 1 -> 2 -> 3 -> 1 -> 4 -> 2", started);
    }

    // 2.1M rows in one partition at W = 1,000: more than 2,048 tiles, so two plans in one sweep
    @Test
    void aSweepOfSeveralPlansSurvivesReconfigurationsAndARestart() {
        long started = System.nanoTime();
        String table = table("many_plans", "");
        for (int i = 0; i < 3; i++) {
            insert(table, i * 700_000L, 700_000);
        }
        configure("many-plans", "many_plans", "snapshot", 1);
        try (RowIdentityChecker.TopicTally tally = tally("many-plans")) {
            awaitRecords(tally, 100_000);
            configure("many-plans", "many_plans", "snapshot", 4);
            awaitRecords(tally, 700_000);
            stack.restartWorker();
            awaitRecords(tally, 1_000_000);
            configure("many-plans", "many_plans", "snapshot", 2);
            awaitExactCopy(table, tally);
        }
        List<String> sweepEntries = sweepEntries("many_plans.orders");
        System.out.println("G-D multi-plan sweep entries: " + sweepEntries);
        assertTrue(
                sweepEntries.stream().anyMatch(e -> e.contains("\"phs\":\"") && e.contains(",")),
                "no sweep entry naming two plans: " + sweepEntries);
        timed("one partition 2.1M rows, two plans, 1 -> 4 -> restart -> 2", started);
    }

    // the sweep entries in the offsets topic: keys with a sweep and no plan index
    private static List<String> sweepEntries(String table) {
        Properties props = consumerProps();
        List<String> entries = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            consumer.partitionsFor("_connect_offsets", Duration.ofSeconds(30))
                    .forEach(p -> partitions.add(new TopicPartition(p.topic(), p.partition())));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
                    String key = new String(record.key(), StandardCharsets.UTF_8);
                    if (key.contains(table)
                            && key.contains("\"sw\":0}")
                            && record.value() != null) {
                        entries.add(
                                key + " -> " + new String(record.value(), StandardCharsets.UTF_8));
                    }
                }
            }
        }
        return entries;
    }
}
