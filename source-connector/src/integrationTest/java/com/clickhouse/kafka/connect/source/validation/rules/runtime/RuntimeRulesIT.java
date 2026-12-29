package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.clickhouse.PartLogSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Each running check, triggered on purpose on a scratch database of a 25.8 server. */
class RuntimeRulesIT {

    private static final String TABLE =
            "CREATE TABLE {db}.t (id UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY id"
                    + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";

    private ClickHouseConnection connection;
    private String database;
    private ClickHouseMetadata metadata;
    private PartLogSource history;
    private String uuidAtStart;

    @BeforeEach
    void createTable() {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
        sql(TABLE);
        sql("INSERT INTO {db}.t VALUES (1, 1), (2, 2)");
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, "t"));
        metadata = new ClickHouseMetadata(connection, config);
        history = PartLogSource.open(connection, config);
        uuidAtStart = metadata.eligibility().table().orElseThrow().uuid();
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    private void sql(String statement) {
        connection.execute(statement.replace("{db}", database));
    }

    // as a task's first cycle reads it, after the logs are flushed
    private Optional<Violation> check() {
        connection.execute("SYSTEM FLUSH LOGS");
        PollCycle cycle =
                PollCycle.builder(database, "t")
                        .table(metadata.eligibility(), uuidAtStart)
                        .server(connection.serverVersion(), "26.8")
                        .statements(history.statements(600))
                        .partEvents(history.partEvents(600))
                        .build();
        return Validators.builtIn().get(ValidatorKey.RUNTIME).firstViolation(cycle);
    }

    private Violation stop(String ruleId, ReasonCode reason) {
        Violation violation = check().orElseThrow();
        assertEquals(ruleId, violation.ruleId(), violation.toString());
        assertEquals(reason, violation.reason());
        return violation;
    }

    @Test
    void anUnchangedTablePasses() {
        sql("INSERT INTO {db}.t VALUES (3, 1)");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aBlockSettingTurnedOffWhileRunningStops() {
        sql("ALTER TABLE {db}.t MODIFY SETTING enable_block_number_column = 0");
        Violation violation = stop("runtime.eligibility", ReasonCode.SETTINGS);
        assertTrue(violation.message().contains("enable_block_number_column = 1"));
    }

    @Test
    void aTableCreatedAgainUnderItsNameStops() {
        sql("DROP TABLE {db}.t SYNC");
        assertTrue(
                stop("runtime.eligibility", ReasonCode.SETTINGS).message().contains("not found"));
        sql(TABLE);
        stop("runtime.table-identity", ReasonCode.SETTINGS);
    }

    @Test
    void aTableOfOneServerReadsThisServersLogs() {
        assertEquals(Optional.empty(), history.cluster());
    }

    @Test
    void aPartitionAttachedIntoTheTableStops() {
        sql(TABLE.replace("{db}.t", "{db}.src"));
        sql("INSERT INTO {db}.src VALUES (10, 1)");
        sql("INSERT INTO {db}.src VALUES (11, 1)");
        sql("OPTIMIZE TABLE {db}.src FINAL");
        sql("ALTER TABLE {db}.t ATTACH PARTITION 1 FROM {db}.src");
        Violation violation = stop("runtime.attach", ReasonCode.ATTACH);
        assertTrue(violation.message().contains("ATTACH PARTITION 1 FROM"), violation.message());
    }

    @Test
    void anAttachedMergedPartStopsWithoutItsStatement() {
        sql(TABLE.replace("{db}.t", "{db}.src"));
        sql("INSERT INTO {db}.src VALUES (10, 1)");
        sql("INSERT INTO {db}.src VALUES (11, 1)");
        sql("OPTIMIZE TABLE {db}.src FINAL");
        sql("ALTER TABLE {db}.t ATTACH PARTITION 1 FROM {db}.src");
        connection.execute("SYSTEM FLUSH LOGS");
        List<PartEvent> events = history.partEvents(600);
        Optional<Violation> violation =
                new AttachRule()
                        .check(
                                PollCycle.builder(database, "t")
                                        .table(metadata.eligibility(), uuidAtStart)
                                        .server(connection.serverVersion(), "26.8")
                                        .partEvents(events)
                                        .build());
        assertTrue(violation.orElseThrow().message().contains("part 1_3_3_1"), events.toString());
    }

    @Test
    void copyingAPartitionOutOfTheTableIsNotAnAttach() {
        sql(TABLE.replace("{db}.t", "{db}.copy"));
        sql("ALTER TABLE {db}.copy ATTACH PARTITION 1 FROM {db}.t");
        assertEquals(Optional.empty(), check());
    }

    @Test
    void droppedPartPlaceholdersAreNotAnAttach() {
        sql("INSERT INTO {db}.t VALUES (3, 1)");
        sql("OPTIMIZE TABLE {db}.t PARTITION 1 FINAL");
        sql("ALTER TABLE {db}.t DROP PART '2_2_2_0'");
        assertEquals(Optional.empty(), check());
    }

    @Test
    void truncateStopsAsAPartitionDropNotAnAttach() {
        sql("TRUNCATE TABLE {db}.t");
        Violation violation = stop("runtime.partition-drop", ReasonCode.PARTITION_DROP);
        assertTrue(violation.message().contains("TRUNCATE TABLE"), violation.message());
    }

    @Test
    void dropPartitionStopsAsAPartitionDropNotAnAttach() {
        sql("ALTER TABLE {db}.t DROP PARTITION 2");
        Violation violation = stop("runtime.partition-drop", ReasonCode.PARTITION_DROP);
        assertTrue(violation.message().contains("DROP PARTITION 2"), violation.message());
    }

    @Test
    void droppingAPartitionOfAnotherTableDoesNotStop() {
        sql(TABLE.replace("{db}.t", "{db}.t2"));
        sql("INSERT INTO {db}.t2 VALUES (1, 1)");
        sql("ALTER TABLE {db}.t2 DROP PARTITION 1");
        sql("TRUNCATE TABLE {db}.t2");
        assertEquals(Optional.empty(), check());
    }

    // slots that read every part as inserted of r, as the task records them
    private List<SlotProgress> delivered(List<Part> parts) {
        List<SlotProgress> slots = new ArrayList<>();
        for (Part part : parts) {
            slots.add(
                    SlotProgress.empty(part.partitionId(), Slots.slotOf(part.minBlock()))
                            .withBlock(part.minBlock(), IntervalSet.empty())
                            .withFingerprint(part, parts));
        }
        return slots;
    }

    @Test
    void aBlockNumberGivenOutAgainAfterItsPartWasLostStops() throws InterruptedException {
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
        ClickHouseMetadata r = new ClickHouseMetadata(connection, config);
        List<SlotProgress> slots = delivered(r.activeParts());
        String uuid = r.eligibility().table().orElseThrow().uuid();
        Validator<PollCycle> rules = Validators.builtIn().get(ValidatorKey.RUNTIME);
        PollCycle.Builder before =
                PollCycle.builder(database, "r")
                        .table(r.eligibility(), uuid)
                        .server(connection.serverVersion(), "26.8");
        assertEquals(
                Optional.empty(),
                rules.firstViolation(before.blocks(r.activeParts(), slots, List.of()).build()));
        // lose the highest part: drop it, let the cleanup remove it, reload the table, and the
        // next insert gets its number (plain MergeTree numbers blocks from the parts on disk)
        sql("ALTER TABLE {db}.r DROP PART 'all_3_3_0'");
        awaitNoOutdatedParts("r");
        sql("DETACH TABLE {db}.r");
        sql("ATTACH TABLE {db}.r");
        sql("INSERT INTO {db}.r VALUES (30)");
        List<Part> now = r.activeParts();
        assertTrue(now.stream().anyMatch(p -> p.name().equals("all_3_3_0")), now.toString());
        Violation violation =
                rules.firstViolation(
                                PollCycle.builder(database, "r")
                                        .table(r.eligibility(), uuid)
                                        .server(connection.serverVersion(), "26.8")
                                        .statements(history.statements(600))
                                        .blocks(now, slots, List.of())
                                        .build())
                        .orElseThrow();
        assertEquals("runtime.block-reuse", violation.ruleId(), violation.toString());
        assertEquals(ReasonCode.REUSE, violation.reason());
        assertTrue(violation.message().contains("block 3"), violation.message());
    }

    private void awaitNoOutdatedParts(String table) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            long parts =
                    connection
                            .query(
                                    "SELECT count() AS n FROM system.parts WHERE database ="
                                            + " {db:String} AND table = {t:String} AND NOT active",
                                    java.util.Map.of("db", database, "t", table))
                            .get(0)
                            .getLong("n");
            if (parts == 0) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("outdated parts of " + table + " were never removed");
    }
}
