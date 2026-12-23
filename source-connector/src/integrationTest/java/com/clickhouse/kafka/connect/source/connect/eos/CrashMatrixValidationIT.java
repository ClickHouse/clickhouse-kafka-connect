package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Gate G-F's crash matrix: each fault twice, at about a quarter and at about 60 % of the rows,
 * during the snapshot of {@value Validation#ROWS_PROPERTY} rows (10M by default) or during as many
 * rows inserted while the connector runs, with {@code reader.threads = 4} and W = 100,000. Every
 * row arrives exactly once, read committed, with no task failed.
 */
@Tag(Validation.TAG)
class CrashMatrixValidationIT {

    private static final long SEED_ROWS = 100_000;
    private static final long SNAPSHOT_BLOCK_ROWS = 250_000;
    private static final long INSERT_ROWS = 50_000;
    private static final Duration INSERT_PAUSE = Duration.ofMillis(400);
    private static final Duration WORKER_DOWN = Duration.ofSeconds(5);
    private static final Duration PAUSED_FOR = Duration.ofSeconds(5);
    private static final double FIRST_FAULT = 0.25;
    private static final double SECOND_FAULT = 0.60;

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

    /** What is done to the running connector, twice per run. */
    enum Fault {
        TASK_KILL,
        WORKER_KILL,
        PAUSE_RESUME,
        RECONFIGURE;

        /** {@code tasks.max} at the start: 1 for the reconfiguration 1 → 4 → 2, else 4. */
        int initialTasks() {
            return this == RECONFIGURE ? 1 : 4;
        }
    }

    /** Where the rows come from while the faults happen. */
    enum Phase {
        SNAPSHOT,
        INCREMENTAL
    }

    static Stream<Arguments> matrix() {
        return Arrays.stream(Phase.values())
                .flatMap(phase -> Arrays.stream(Fault.values()).map(f -> Arguments.of(f, phase)));
    }

    @ParameterizedTest(name = "{0} during the {1}")
    @MethodSource("matrix")
    void everyRowArrivesOnceThroughTwoFaults(Fault fault, Phase phase) {
        long rows = Validation.rows();
        String name = ("crash_" + fault + "_" + phase).toLowerCase(Locale.ROOT);
        try (ValidationRun run =
                new ValidationRun(stack, clickhouse, name, " PARTITION BY intDiv(id, 1000000)")) {
            long[] rowsInAtFaults;
            switch (phase) {
                case SNAPSHOT:
                    rowsInAtFaults = duringTheSnapshot(run, fault, rows);
                    break;
                case INCREMENTAL:
                    rowsInAtFaults = duringInserts(run, fault, rows);
                    break;
                default:
                    throw new IllegalArgumentException(phase.name());
            }
            run.awaitExactCopy(name);
            // the copy is checked first, so a fault that came too late still shows its counts
            for (long rowsIn : rowsInAtFaults) {
                assertTrue(rowsIn < rows, "a fault came after the " + phase + ": " + rowsIn);
            }
        }
    }

    // returns the records committed at each fault: below the row count, it hit the snapshot
    private static long[] duringTheSnapshot(ValidationRun run, Fault fault, long rows) {
        for (long from = 0; from < rows; from += SNAPSHOT_BLOCK_ROWS) {
            run.insert(from, Math.min(SNAPSHOT_BLOCK_ROWS, rows - from), SNAPSHOT_BLOCK_ROWS);
        }
        run.configure(Map.of("tasks.max", Integer.toString(fault.initialTasks())));
        long[] recordsAtFaults = new long[2];
        for (int n = 1; n <= 2; n++) {
            long at = run.awaitRecords((long) (rows * (n == 1 ? FIRST_FAULT : SECOND_FAULT)));
            apply(run, fault, n);
            run.note(fault + " #" + n + " at " + at + " records of " + rows);
            recordsAtFaults[n - 1] = at;
        }
        return recordsAtFaults;
    }

    // returns the rows inserted as each fault began: below the row count, inserts were going on
    private static long[] duringInserts(ValidationRun run, Fault fault, long rows) {
        run.insert(0, SEED_ROWS, SEED_ROWS);
        run.configure(Map.of("tasks.max", Integer.toString(fault.initialTasks())));
        run.awaitRecords(SEED_ROWS);
        long[] insertedAtFaults = new long[2];
        try (BackgroundInserts inserts =
                new BackgroundInserts(run, 1_000_000_000L, rows, INSERT_ROWS, INSERT_PAUSE)) {
            for (int n = 1; n <= 2; n++) {
                long due = (long) (rows * (n == 1 ? FIRST_FAULT : SECOND_FAULT));
                ConnectStack.await(
                        Duration.ofMinutes(10), () -> inserts.inserted() >= due, due + " inserted");
                long records = run.records();
                insertedAtFaults[n - 1] = inserts.inserted();
                apply(run, fault, n);
                run.note(
                        fault
                                + " #"
                                + n
                                + " began with "
                                + insertedAtFaults[n - 1]
                                + " of "
                                + rows
                                + " inserted, "
                                + records
                                + " records; "
                                + inserts.inserted()
                                + " inserted when it ended");
            }
            inserts.awaitDone(Duration.ofMinutes(20));
        }
        return insertedAtFaults;
    }

    private static void apply(ValidationRun run, Fault fault, int n) {
        String connector = "/connectors/" + run.name();
        switch (fault) {
            case TASK_KILL:
                if (n == 1) {
                    stack.post(connector + "/tasks/0/restart");
                } else {
                    stack.post(connector + "/restart?includeTasks=true&onlyFailed=false");
                }
                break;
            case WORKER_KILL:
                stack.killWorker(WORKER_DOWN);
                break;
            case PAUSE_RESUME:
                stack.put(connector + "/pause", Map.of());
                ConnectStack.sleep(PAUSED_FOR);
                stack.put(connector + "/resume", Map.of());
                break;
            case RECONFIGURE:
                run.configure(Map.of("tasks.max", n == 1 ? "4" : "2"));
                break;
            default:
                throw new IllegalArgumentException(fault.name());
        }
    }
}
