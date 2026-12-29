package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Gate G-F's injected faults, each on snapshot and incremental reads of {@value
 * Validation#ROWS_PROPERTY} rows (10M by default): ClickHouse killed mid-read, the only broker
 * killed, merges and {@code OPTIMIZE FINAL} all along, an outage that leaves a backlog for a
 * catch-up round, and one huge insert read in key slices through a worker kill and a merge.
 */
@Tag(Validation.TAG)
class FaultInjectionValidationIT {

    private static final String PARTITIONED = " PARTITION BY intDiv(id, 1000000)";
    private static final long INSERT_ROWS = 50_000;
    // about 100,000 rows a second, so a fault halfway through the inserts lands while they go on
    private static final Duration INSERT_PAUSE = Duration.ofMillis(400);
    private static final Duration DOWN = Duration.ofSeconds(5);
    private static final Duration INSERTS_TIMEOUT = Duration.ofMinutes(30);
    private static final long INSERT_FROM = 1_000_000_000L;
    private static final Pattern ROUND = Pattern.compile("catch-up round (\\d+) reads blocks");

    private static ConnectStack stack;
    private static ClickHouseConnection clickhouse;

    @BeforeAll
    static void startStack() {
        stack = new ConnectStack(Validation.stackOptions());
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

    @Test
    void clickHouseKilledMidSnapshotAndMidInsertsLosesNothing() {
        snapshotThenInsertsWithAFaultInEach("fault_clickhouse_restart", stack::restartClickHouse);
    }

    @Test
    void theBrokerKilledMidSnapshotAndMidInsertsLosesNothing() {
        snapshotThenInsertsWithAFaultInEach("fault_broker_restart", stack::restartKafka);
    }

    // half the rows before the start, killed at a quarter of them; the other half inserted while
    // the connector runs, killed again halfway through the inserts
    private static void snapshotThenInsertsWithAFaultInEach(String name, Consumer<Duration> fault) {
        long half = Validation.rows() / 2;
        try (ValidationRun run = new ValidationRun(stack, clickhouse, name, PARTITIONED)) {
            insertInBlocks(run, 0, half, 250_000);
            run.configure(Map.of("tasks.max", "4"));
            long atFirst = run.awaitRecords(half / 4);
            long insertedAtSecond;
            fault.accept(DOWN);
            run.note("first fault at " + atFirst + " records of " + half + " in the snapshot");
            try (BackgroundInserts inserts =
                    new BackgroundInserts(run, INSERT_FROM, half, INSERT_ROWS, INSERT_PAUSE)) {
                ConnectStack.await(
                        INSERTS_TIMEOUT, () -> inserts.inserted() >= half / 2, "half the inserts");
                long atSecond = run.records();
                insertedAtSecond = inserts.inserted();
                fault.accept(DOWN);
                run.note(
                        "second fault began with "
                                + insertedAtSecond
                                + " of "
                                + half
                                + " inserted, at "
                                + atSecond
                                + " records; "
                                + inserts.inserted()
                                + " inserted when it ended; an insert failed: "
                                + (inserts.firstFailure() != null));
                inserts.awaitDone(INSERTS_TIMEOUT);
            }
            run.awaitExactCopy(name);
            assertTrue(atFirst < half, "the first fault came after the snapshot");
            assertTrue(insertedAtSecond < half, "the second fault came after the inserts");
        }
    }

    // parts of 20,000 rows merging on their own, OPTIMIZE FINAL every few seconds, inserts going on
    @Test
    void mergesAndOptimizeDuringSnapshotAndIncrementalReadsLoseNothing() {
        String name = "fault_merges_optimize";
        long half = Validation.rows() / 2;
        try (ValidationRun run = new ValidationRun(stack, clickhouse, name, PARTITIONED)) {
            insertInBlocks(run, 0, half, 20_000);
            AtomicBoolean optimizing = new AtomicBoolean(true);
            int[] optimizes = new int[1];
            Thread optimizer =
                    new Thread(
                            () -> {
                                while (optimizing.get()) {
                                    try {
                                        clickhouse.execute(
                                                "OPTIMIZE TABLE " + run.table() + " FINAL");
                                        optimizes[0]++;
                                    } catch (RuntimeException e) {
                                        // a merge already running on the same parts; try again
                                        run.note("OPTIMIZE failed: " + e.getMessage());
                                    }
                                    ConnectStack.sleep(Duration.ofSeconds(3));
                                }
                            },
                            "optimizer");
            run.configure(Map.of("tasks.max", "4"));
            optimizer.start();
            try (BackgroundInserts inserts =
                    new BackgroundInserts(run, INSERT_FROM, half, 20_000, INSERT_PAUSE)) {
                inserts.awaitDone(INSERTS_TIMEOUT);
            } finally {
                optimizing.set(false);
                join(optimizer);
            }
            run.note(optimizes[0] + " OPTIMIZE FINAL during the run");
            run.awaitExactCopy(name);
            assertTrue(optimizes[0] > 1, "too few OPTIMIZE runs: " + optimizes[0]);
        }
    }

    // stopped after a small snapshot, the table grows by the whole row count in 50,000-row
    // blocks, and the resumed connector plans a round. Rounds are planned per partition, so the
    // table has one: the backlog must pass the default 104 blocks and 5.2M rows in a partition.
    @Test
    void anOutageBacklogIsReadAsACatchUpRoundExactlyOnce() {
        String name = "fault_outage_round";
        long rows = Validation.rows();
        try (ValidationRun run = new ValidationRun(stack, clickhouse, name, "")) {
            run.insert(0, 100_000, 100_000);
            run.configure(Map.of("tasks.max", "4"));
            run.awaitRecords(100_000);
            run.stop();
            String logsBefore = stack.connect.getLogs();
            insertInBlocks(run, INSERT_FROM, rows, 50_000);
            run.resume();
            run.awaitExactCopy(name);
            int rounds = rounds(stack.connect.getLogs().substring(logsBefore.length()));
            run.note(rounds + " catch-up rounds planned");
            assertTrue(rounds >= 1, "no catch-up round was planned");
        }
    }

    // one INSERT of every row as one block, in an unpartitioned table at W = 100,000: read in key
    // slices; the worker is killed mid-slices, then the block merges mid-slices
    @Test
    void aHugeInsertInKeySlicesSurvivesAWorkerKillAndAMergeMidSlices() {
        String name = "fault_huge_insert";
        long rows = Validation.rows();
        try (ValidationRun run = new ValidationRun(stack, clickhouse, name, "")) {
            run.insert(0, 1_000, 1_000);
            run.configure(Map.of("tasks.max", "2"));
            run.awaitRecords(1_000);
            clickhouse.execute("SYSTEM STOP MERGES " + run.table());
            run.insert(INSERT_FROM, rows, rows);
            long atKill = run.awaitRecords(rows / 3);
            stack.killWorker(DOWN);
            long atMerge = run.awaitRecords(2 * rows / 3);
            run.insert(2 * INSERT_FROM, 1_000, 1_000);
            clickhouse.execute("SYSTEM START MERGES " + run.table());
            clickhouse.execute("OPTIMIZE TABLE " + run.table() + " FINAL");
            run.note("worker kill at " + atKill + " records, merge at " + atMerge);
            run.awaitExactCopy(name);
            long slices = sliceEntries(name);
            run.note(slices + " key slices committed");
            assertTrue(atMerge < rows, "the merge came after the last slice: " + atMerge);
            assertTrue(slices > rows / 200_000, "the huge insert wasn't read in key slices");
        }
    }

    private static void insertInBlocks(ValidationRun run, long from, long rows, long blockRows) {
        long perInsert = Math.max(blockRows, 1_000_000);
        for (long done = 0; done < rows; done += perInsert) {
            run.insert(from + done, Math.min(perInsert, rows - done), blockRows);
        }
    }

    private static long sliceEntries(String name) {
        long slices = 0;
        for (JsonNode entry : stack.get("/connectors/" + name + "/offsets").path("offsets")) {
            if (entry.path("partition").has("sl")) {
                slices++;
            }
        }
        return slices;
    }

    private static int rounds(String logs) {
        Matcher matcher = ROUND.matcher(logs);
        int rounds = 0;
        while (matcher.find()) {
            rounds++;
        }
        return rounds;
    }

    private static void join(Thread thread) {
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
