package com.clickhouse.kafka.connect.source.connect.guard;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.clickhouse.PartLogSource;
import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.ReusedBlockNumberException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The running checks over cycles, on a 25.8 server: what one cycle can't see, the next does. */
class RuntimeGuardsIT {

    private ClickHouseConnection connection;
    private String database;
    private long now = 1_000_000;

    private final Clock clock =
            new Clock() {
                @Override
                public ZoneId getZone() {
                    return ZoneId.of("UTC");
                }

                @Override
                public Clock withZone(ZoneId zone) {
                    return this;
                }

                @Override
                public Instant instant() {
                    return Instant.ofEpochMilli(now);
                }
            };

    @BeforeEach
    void createDatabase() {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    private void sql(String statement) {
        connection.execute(statement.replace("{db}", database));
    }

    @Test
    void aReusedNumberThatAMergeTakesBeforeTheNextCycleStillStops() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.r (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS"
                        + " enable_block_number_column = 1, enable_block_offset_column = 1,"
                        + " old_parts_lifetime = 1, cleanup_delay_period = 1,"
                        + " cleanup_delay_period_random_add = 0,"
                        + " cleanup_thread_preferred_points_per_iteration = 0");
        for (int id = 1; id <= 3; id++) {
            sql("INSERT INTO {db}.r VALUES (" + id + ")");
        }
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, "r"));
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
        List<Part> read = metadata.activeParts();
        List<SlotProgress> slots = new ArrayList<>();
        for (Part part : read) {
            slots.add(
                    SlotProgress.empty(part.partitionId(), Slots.slotOf(part.minBlock()))
                            .withBlock(part.minBlock(), IntervalSet.empty())
                            .withFingerprint(part, read));
        }
        RuntimeGuards guards =
                RuntimeGuards.of(
                        config,
                        Validators.builtIn(),
                        metadata,
                        PartLogSource.open(connection, config),
                        metadata.eligibility().table().orElseThrow(),
                        connection.serverVersion(),
                        Retries.none(),
                        clock);
        guards.check(parts -> slots, List.of());
        // the highest part is lost: dropped and cleaned up; a cycle sees it gone
        sql("ALTER TABLE {db}.r DROP PART 'all_3_3_0'");
        awaitNoOutdatedParts();
        now += RuntimeGuards.MIN_INTERVAL_MS;
        guards.check(parts -> slots, List.of());
        // the table loads again, an insert gets block 3 and a merge takes it before a cycle
        sql("DETACH TABLE {db}.r");
        sql("ATTACH TABLE {db}.r");
        sql("INSERT INTO {db}.r VALUES (30)");
        sql("OPTIMIZE TABLE {db}.r FINAL");
        assertTrue(
                metadata.activeParts().stream().noneMatch(Part::isFresh),
                metadata.activeParts().toString());
        now += RuntimeGuards.MIN_INTERVAL_MS;
        ReusedBlockNumberException stop =
                assertThrows(
                        ReusedBlockNumberException.class,
                        () -> guards.check(parts -> slots, List.of()));
        assertTrue(stop.getMessage().contains("block 3"), stop.getMessage());
    }

    @Test
    void aMergeAcrossADroppedDeliveredPartDoesNotStop() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.r (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS"
                        + " enable_block_number_column = 1, enable_block_offset_column = 1,"
                        + " old_parts_lifetime = 1, cleanup_delay_period = 1,"
                        + " cleanup_delay_period_random_add = 0,"
                        + " cleanup_thread_preferred_points_per_iteration = 0");
        for (int id = 1; id <= 3; id++) {
            sql("INSERT INTO {db}.r VALUES (" + id + ")");
        }
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, "r"));
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
        List<Part> read = metadata.activeParts();
        List<SlotProgress> slots = new ArrayList<>();
        for (Part part : read) {
            slots.add(
                    SlotProgress.empty(part.partitionId(), Slots.slotOf(part.minBlock()))
                            .withBlock(part.minBlock(), IntervalSet.empty())
                            .withFingerprint(part, read));
        }
        RuntimeGuards guards =
                RuntimeGuards.of(
                        config,
                        Validators.builtIn(),
                        metadata,
                        PartLogSource.open(connection, config),
                        metadata.eligibility().table().orElseThrow(),
                        connection.serverVersion(),
                        Retries.none(),
                        clock);
        guards.check(parts -> slots, List.of());
        sql("ALTER TABLE {db}.r DROP PART 'all_2_2_0'");
        awaitNoOutdatedParts();
        now += RuntimeGuards.MIN_INTERVAL_MS;
        guards.check(parts -> slots, List.of());
        sql("OPTIMIZE TABLE {db}.r FINAL");
        assertTrue(
                metadata.activeParts().stream().anyMatch(p -> p.name().startsWith("all_1_3_")),
                metadata.activeParts().toString());
        now += RuntimeGuards.MIN_INTERVAL_MS;
        guards.check(parts -> slots, List.of());
    }

    private void awaitNoOutdatedParts() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            long outdated =
                    connection
                            .query(
                                    "SELECT count() AS n FROM system.parts WHERE database ="
                                            + " {db:String} AND table = 'r' AND NOT active",
                                    Map.of("db", database))
                            .get(0)
                            .getLong("n");
            if (outdated == 0) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("outdated parts were never removed");
    }
}
