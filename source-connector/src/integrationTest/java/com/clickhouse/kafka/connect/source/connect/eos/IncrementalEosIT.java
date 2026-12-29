package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Phase 6 gate: new inserts reach Kafka exactly once through a Connect worker in exactly-once mode,
 * during and after the snapshot, across a worker restart, and in {@code incremental} mode from an
 * empty table (the empty-start-set bug, B10).
 */
class IncrementalEosIT {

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

    private static String table(String database) {
        return table(database, "");
    }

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
                        + BLOCK_SETTINGS);
        return table;
    }

    // one insert is one block and one fresh part
    private static void insert(String table, long from, long rows) {
        clickhouse.execute(
                "INSERT INTO "
                        + table
                        + " SELECT number, number % 7, toString(number) FROM"
                        + " numbers("
                        + from
                        + ", "
                        + rows
                        + ")");
    }

    private static void startConnector(String name, String database, String mode, int tasks) {
        Map<String, String> props = stack.connectorProps(database, "orders");
        props.put("topic", name);
        props.put("mode", mode);
        props.put("tasks.max", Integer.toString(tasks));
        props.put("max.rows.per.transaction", "5000");
        stack.put("/connectors/" + name + "/config", props);
    }

    private static void awaitExactCopy(String table, String topic) {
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
        assertTrue(last[0].exact(), last[0].toString());
    }

    private static void pause() {
        try {
            Thread.sleep(1_500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void insertsDuringAndAfterTheSnapshotArriveOnce() {
        String table = table("inc_during");
        for (int i = 0; i < 4; i++) {
            insert(table, i * 50_000L, 50_000);
        }
        startConnector("inc-during", "inc_during", "snapshot_then_incremental", 2);
        // during the snapshot, then after it, with a merge in between
        for (int i = 0; i < 20; i++) {
            insert(table, 1_000_000L + i * 1_000L, 1_000);
            if (i == 10) {
                clickhouse.execute("OPTIMIZE TABLE " + table);
            }
            pause();
        }
        awaitExactCopy(table, "inc-during");
    }

    @Test
    void aWorkerRestartBetweenInsertsLosesAndRepeatsNothing() {
        String table = table("inc_restart");
        insert(table, 0, 100_000);
        startConnector("inc-restart", "inc_restart", "snapshot_then_incremental", 2);
        for (int i = 0; i < 8; i++) {
            insert(table, 1_000_000L + i * 1_000L, 1_000);
            pause();
        }
        stack.restartWorker();
        for (int i = 8; i < 16; i++) {
            insert(table, 1_000_000L + i * 1_000L, 1_000);
            pause();
        }
        awaitExactCopy(table, "inc-restart");
    }

    // A partition born after the first plan is the slots' alone. The restart plans the snapshot
    // again, and that partition has no committed tile: its plan must leave out what the slots sent.
    @Test
    void aPartitionCreatedAfterThePlanIsNotSentAgainAfterARestart() {
        String table = table("inc_parts", " PARTITION BY intDiv(id, 1000000)");
        insert(table, 0, 100_000);
        startConnector("inc-parts", "inc_parts", "snapshot_then_incremental", 2);
        // the snapshot is planned and sent before the new partition exists
        awaitExactCopy(table, "inc-parts");
        for (int i = 0; i < 8; i++) {
            insert(table, 1_000_000L + i * 1_000L, 1_000);
            pause();
        }
        // every block of the new partition is delivered by its slot before the restart
        awaitExactCopy(table, "inc-parts");
        stack.restartWorker();
        for (int i = 8; i < 12; i++) {
            insert(table, 1_000_000L + i * 1_000L, 1_000);
            insert(table, 2_000_000L + i * 1_000L, 1_000);
            pause();
        }
        awaitExactCopy(table, "inc-parts");
    }

    @Test
    void B10IncrementalFromAnEmptyTableKeepsInsertsMadeAroundARestart() {
        String table = table("inc_empty");
        startConnector("inc-empty", "inc_empty", "incremental", 2);
        pause();
        pause();
        stack.restartWorker();
        // made while the connector restarts, and after: all of them are new data
        for (int i = 0; i < 10; i++) {
            insert(table, i * 1_000L, 1_000);
            pause();
        }
        awaitExactCopy(table, "inc-empty");
    }
}
