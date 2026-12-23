package com.clickhouse.kafka.connect.source.validation.rules.table;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.ConnectorFactory;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TableRulesIT {

    private static List<String> problems(TableSnapshot snapshot) {
        return new Checkpoints(Validators.builtIn())
                .table(snapshot, FORMAT).violations().stream()
                        .map(Violation::message)
                        .collect(Collectors.toList());
    }

    private static final SourceConfig CONFIG =
            new SourceConfig(ClickHouseServer.props("shop", "orders"));
    private static final RecordFormat FORMAT =
            RecordFormat.of(ConnectorFactory.converters(CONFIG), CONFIG);

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";

    private ClickHouseConnection connection;
    private String database;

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

    private List<String> problems(String table) {
        ClickHouseMetadata metadata =
                new ClickHouseMetadata(
                        connection, new SourceConfig(ClickHouseServer.props(database, table)));
        return problems(metadata.snapshot());
    }

    @Test
    void eligibleTablePasses() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.t SELECT number, 'x' FROM numbers(100)");
        sql("INSERT INTO {db}.t SELECT number, 'y' FROM numbers(100)");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void jsonColumnIsRefused() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, ts JSON) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        List<String> problems = problems("t");
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("column ts has type JSON"), problems.get(0));
    }

    @Test
    void emptyTableWithSettingsOnIsEligible() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void settingsOffIsRefused() {
        sql(
                "CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id"
                        + " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 0");
        List<String> problems = problems("t");
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("MODIFY SETTING"), problems.get(0));
    }

    @Test
    void legacyPartIsRefusedUntilRewritten() {
        sql(
                "CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id"
                        + " SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0");
        sql("INSERT INTO {db}.t SELECT number FROM numbers(10)");
        sql("INSERT INTO {db}.t SELECT number FROM numbers(10, 10)");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        sql(
                "ALTER TABLE {db}.t MODIFY SETTING enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        List<String> problems = problems("t");
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("OPTIMIZE TABLE"), problems.get(0));

        sql("OPTIMIZE TABLE {db}.t FINAL");
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void randDefaultStoredInEveryPartIsEligible() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, r UInt32 DEFAULT rand()) ENGINE = MergeTree"
                        + " ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.t (id) VALUES (1)");
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void randDefaultAddedLaterOutsideTheSortKeyIsEligible() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.t VALUES (1)");
        sql("ALTER TABLE {db}.t ADD COLUMN r UInt32 DEFAULT rand()");
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void randSortKeyColumnAddedLaterIsRefusedOrImpossible() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.t VALUES (1)");
        try {
            sql("ALTER TABLE {db}.t ADD COLUMN k UInt32 DEFAULT rand(), MODIFY ORDER BY (id, k)");
        } catch (RuntimeException e) {
            // 25.8 forbids a new column with a default in the sort key, so this can't happen there
            assertTrue(
                    String.valueOf(e.getCause()).contains("forbidden")
                            || String.valueOf(e.getMessage()).contains("forbidden"),
                    e.toString());
            return;
        }
        List<String> problems = problems("t");
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("MATERIALIZE COLUMN k"), problems.get(0));
        sql("ALTER TABLE {db}.t MATERIALIZE COLUMN k SETTINGS mutations_sync = 2");
        assertEquals(List.of(), problems("t"));
    }

    @Test
    void logEngineIsRefused() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = Log");
        assertTrue(problems("t").get(0).contains("engine Log"), problems("t").toString());
    }

    @Test
    void missingTableIsReported() {
        assertEquals(List.of("table " + database + ".nope not found"), problems("nope"));
    }

    @Test
    void columnNamedLikeAReaderColumnIsRefused() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, __part String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        assertTrue(problems("t").get(0).contains("column __part"), problems("t").toString());
    }
}
