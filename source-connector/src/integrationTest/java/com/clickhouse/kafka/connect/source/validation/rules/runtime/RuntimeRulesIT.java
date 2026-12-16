package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.clickhouse.PartLogSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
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
}
