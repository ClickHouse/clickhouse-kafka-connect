package com.clickhouse.kafka.connect.source.connect.eos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Part;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.clickhouse.ClickHouseContainer;

/**
 * The part list a task reads right after a ClickHouse restart is the whole list, never the part of
 * it loaded so far: with {@code async_load_databases} (on by default) the server answers queries
 * while it still loads its tables, and a read of {@code system.parts} waits until the table is
 * loaded. The incremental start set and the start-time checks of committed sweeps and rounds rely
 * on it, as each reads the part list once and takes it as the table's truth.
 */
class ClickHouseRestartMetadataIT {

    private static final String DATABASE = "restart_load";
    private static final String TABLE = "t";
    // one part a partition, so loading the table takes seconds and no merge changes the list
    private static final int PARTS = 3_000;
    private static final int OTHER_TABLES = 200;
    // a slow server makes the loading window wide enough to be read during it
    private static final long NANO_CPUS = 500_000_000L;
    private static final int HTTP_PORT = 8123;
    private static final int NATIVE_PORT = 9000;
    private static final Duration RESTART_TIMEOUT = Duration.ofMinutes(3);
    private static final String TABLE_JOBS_PENDING =
            "SELECT count() AS pending FROM system.asynchronous_loader WHERE status != 'OK'"
                    + " AND job IN ('load table "
                    + DATABASE
                    + "."
                    + TABLE
                    + "', 'startup table "
                    + DATABASE
                    + "."
                    + TABLE
                    + "')";

    private static ClickHouseContainer clickhouse;
    private static ClickHouseConnection connection;

    @BeforeAll
    static void startClickHouse() {
        clickhouse =
                new ClickHouseContainer(ConnectStack.CLICKHOUSE_IMAGE)
                        .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                        .withCreateContainerCmdModifier(
                                cmd -> cmd.getHostConfig().withNanoCPUs(NANO_CPUS));
        ContainerFaults.bindHostPorts(
                clickhouse, ContainerFaults.freeHostPorts(HTTP_PORT, NATIVE_PORT));
        clickhouse.start();
        connection = ClickHouseConnection.open(config("default"));
    }

    @AfterAll
    static void stopClickHouse() {
        if (connection != null) {
            connection.close();
        }
        if (clickhouse != null) {
            clickhouse.stop();
        }
    }

    private static SourceConfig config(String database) {
        Map<String, String> props = new HashMap<>();
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        props.put(
                SourceConfig.URL,
                "http://" + clickhouse.getHost() + ":" + clickhouse.getMappedPort(HTTP_PORT));
        props.put(SourceConfig.USER, clickhouse.getUsername());
        props.put(SourceConfig.PASSWORD, clickhouse.getPassword());
        props.put(SourceConfig.DATABASE, database);
        props.put(SourceConfig.TABLE, TABLE);
        return new SourceConfig(props);
    }

    @Test
    void aPartListReadWhileTheTableLoadsAfterARestartIsTheWholeList() {
        connection.execute("CREATE DATABASE " + DATABASE);
        connection.execute(
                "CREATE TABLE "
                        + DATABASE
                        + "."
                        + TABLE
                        + " (id UInt64) ENGINE = MergeTree PARTITION BY id ORDER BY id"
                        + " SETTINGS parts_to_throw_insert = 100000, max_parts_in_total = 100000");
        connection.execute(
                "INSERT INTO "
                        + DATABASE
                        + "."
                        + TABLE
                        + " SELECT number FROM numbers("
                        + PARTS
                        + ") SETTINGS max_partitions_per_insert_block = 0");
        for (int i = 0; i < OTHER_TABLES; i++) {
            connection.execute(
                    "CREATE TABLE "
                            + DATABASE
                            + ".other_"
                            + i
                            + " (id UInt64) ENGINE = MergeTree ORDER BY id");
        }
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config(DATABASE));
        List<Part> before = metadata.activeParts();
        assertEquals(PARTS, before.size());

        ContainerFaults.kill(clickhouse);
        ContainerFaults.start(clickhouse);

        List<String> answers = new ArrayList<>();
        int readWhileLoading = 0;
        long deadline = System.nanoTime() + RESTART_TIMEOUT.toNanos();
        boolean loaded = false;
        while (!loaded) {
            assertTrue(System.nanoTime() < deadline, "ClickHouse loaded the table in time");
            Long pending = pendingTableJobs();
            if (pending == null) {
                continue; // not listening yet
            }
            List<Part> parts;
            try {
                parts = metadata.activeParts();
            } catch (RuntimeException notAnswered) {
                continue;
            }
            answers.add(pending + " pending: " + parts.size() + " parts");
            assertEquals(before, parts, "the part list read with " + pending + " jobs pending");
            if (pending > 0) {
                readWhileLoading++;
            }
            loaded = pending == 0;
        }
        assertTrue(readWhileLoading > 0, "no read while the table loaded: " + answers);
    }

    // the table's load and startup jobs not yet done, or null if ClickHouse doesn't answer
    private static Long pendingTableJobs() {
        try {
            return connection.query(TABLE_JOBS_PENDING, Map.of()).get(0).getLong("pending");
        } catch (RuntimeException notAnswered) {
            ConnectStack.sleep(Duration.ofMillis(100));
            return null;
        }
    }
}
