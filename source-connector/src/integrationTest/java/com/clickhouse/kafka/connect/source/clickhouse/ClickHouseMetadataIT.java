package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ClickHouseMetadataIT {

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

    private ClickHouseMetadata metadata(String table) {
        return new ClickHouseMetadata(
                connection, new SourceConfig(ClickHouseServer.props(database, table)));
    }

    @Test
    void tableInfoReadsEngineAndSortKey() {
        sql(
                "CREATE TABLE {db}.orders (id UInt64, ts DateTime) ENGINE = MergeTree"
                        + " ORDER BY (id, ts)"
                        + BLOCK_SETTINGS);
        TableInfo table = metadata("orders").snapshot().table().orElseThrow();
        assertEquals("MergeTree", table.engine());
        assertEquals("id, ts", table.sortingKey());
        assertFalse(table.uuid().isEmpty());
        assertTrue(metadata("missing").snapshot().table().isEmpty());
        assertEquals("Atomic", metadata("orders").snapshot().databaseEngine());
    }

    @Test
    void columnsInOrderWithDefaults() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, created DateTime DEFAULT now(), note String)"
                        + " ENGINE = MergeTree ORDER BY id");
        List<Column> columns = metadata("t").snapshot().columns();
        assertEquals(
                List.of("id", "created", "note"),
                columns.stream().map(Column::name).collect(Collectors.toList()));
        assertEquals("DateTime", columns.get(1).type());
        assertEquals("DEFAULT", columns.get(1).defaultKind());
        assertEquals("now()", columns.get(1).defaultExpression());
        assertEquals("", columns.get(0).defaultKind());
    }

    @Test
    void activePartsHaveBlockRanges() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("SYSTEM STOP MERGES {db}.t");
        for (int i = 0; i < 3; i++) {
            sql("INSERT INTO {db}.t SELECT number FROM numbers(" + (10 * i) + ", 10)");
        }
        List<Part> fresh = metadata("t").activeParts();
        assertEquals(3, fresh.size());
        assertTrue(fresh.stream().allMatch(Part::isFresh));
        assertEquals(3, fresh.stream().map(Part::minBlock).distinct().count());
        assertEquals(30, fresh.stream().mapToLong(Part::rows).sum());

        sql("SYSTEM START MERGES {db}.t");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        List<Part> merged = metadata("t").activeParts();
        assertEquals(1, merged.size());
        Part part = merged.get(0);
        assertFalse(part.isFresh());
        assertEquals(fresh.get(0).minBlock(), part.minBlock());
        assertEquals(fresh.get(2).maxBlock(), part.maxBlock());
        assertFalse(part.hashOfAllFiles().isEmpty());
    }

    @Test
    void settingsFromTheTableAndTheServerDefault() {
        sql("CREATE TABLE {db}.on (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("CREATE TABLE {db}.off (id UInt64) ENGINE = MergeTree ORDER BY id");
        assertEquals(
                "1", metadata("on").snapshot().setting("enable_block_number_column").orElseThrow());
        assertEquals(
                "1", metadata("on").snapshot().setting("enable_block_offset_column").orElseThrow());
        String serverDefault =
                metadata("off").snapshot().setting("enable_block_number_column").orElseThrow();
        assertTrue(Set.of("0", "1").contains(serverDefault), serverDefault);
    }

    @Test
    void legacyPartsAreFound() {
        sql(
                "CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id"
                        + " SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0");
        sql("INSERT INTO {db}.t SELECT number FROM numbers(10)");
        sql("INSERT INTO {db}.t SELECT number FROM numbers(10, 10)");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        sql(
                "ALTER TABLE {db}.t MODIFY SETTING enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        sql("INSERT INTO {db}.t SELECT number FROM numbers(20, 10)");

        Set<String> legacy = metadata("t").snapshot().legacyParts();
        assertEquals(1, legacy.size(), legacy.toString());

        sql("OPTIMIZE TABLE {db}.t FINAL");
        assertEquals(Set.of(), metadata("t").snapshot().legacyParts());
    }

    @Test
    void metadataWorksForUnusualTableNames() {
        sql(
                "CREATE TABLE {db}.`my-table.v2` (id UInt64) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.`my-table.v2` VALUES (1)");
        ClickHouseMetadata metadata = metadata("my-table.v2");
        assertEquals("MergeTree", metadata.snapshot().table().orElseThrow().engine());
        assertEquals(1, metadata.activeParts().size());
        assertEquals(1, metadata.snapshot().columns().size());
    }

    @Test
    void columnsAddedLaterAreMissingFromOlderParts() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.t VALUES (1)");
        sql("ALTER TABLE {db}.t ADD COLUMN r UInt32 DEFAULT rand()");
        sql("INSERT INTO {db}.t (id) VALUES (2)");
        assertEquals(Set.of("r"), metadata("t").snapshot().columnsMissingFromSomeParts());
        sql("ALTER TABLE {db}.t MATERIALIZE COLUMN r SETTINGS mutations_sync = 2");
        assertEquals(Set.of(), metadata("t").snapshot().columnsMissingFromSomeParts());
    }

    @Test
    void sortKeyColumnsAreMarked() {
        sql(
                "CREATE TABLE {db}.t (id UInt64, ts DateTime, note String) ENGINE = MergeTree"
                        + " ORDER BY (toDate(ts), id)"
                        + BLOCK_SETTINGS);
        List<Column> columns = metadata("t").snapshot().columns();
        assertEquals(
                List.of(true, true, false),
                columns.stream().map(Column::inSortingKey).collect(Collectors.toList()));
    }

    @Test
    void snapshotTakesAtMostFiveQueries() {
        sql("CREATE TABLE {db}.t (id UInt64) ENGINE = MergeTree ORDER BY id");
        ClickHouseMetadata metadata = metadata("t");
        String start = now();
        metadata.snapshot();
        String end = now();
        connection.execute("SYSTEM FLUSH LOGS");
        long queries =
                connection
                        .query(
                                "SELECT count() AS n FROM system.query_log"
                                        + " WHERE type = 'QueryFinish' AND query_kind = 'Select'"
                                        + " AND event_time_microseconds"
                                        + " BETWEEN toDateTime64({start:String}, 6)"
                                        + " AND toDateTime64({end:String}, 6)"
                                        + " AND query NOT LIKE '%now64%'",
                                Map.of("start", start, "end", end))
                        .get(0)
                        .getLong("n");
        assertTrue(queries > 0 && queries <= 5, queries + " queries");
    }

    private String now() {
        return connection.query("SELECT toString(now64(6)) AS t", Map.of()).get(0).getString("t");
    }

    @Test
    void emptyTableHasASnapshotUnderAnEmptyResultProfile() {
        // a profile can make a keyless aggregation over no rows return no row at all
        sql("CREATE TABLE {db}.e (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        String user = "empty_" + database;
        sql(
                "CREATE SETTINGS PROFILE "
                        + user
                        + " SETTINGS empty_result_for_aggregation_by_empty_set = 1");
        sql("CREATE USER " + user + " IDENTIFIED BY 'x' SETTINGS PROFILE '" + user + "'");
        sql("GRANT SELECT ON *.* TO " + user);
        Map<String, String> props = ClickHouseServer.props(database, "e");
        props.put(SourceConfig.USER, user);
        props.put(SourceConfig.PASSWORD, "x");
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection profiled = ClickHouseConnection.open(config)) {
            TableSnapshot snapshot = new ClickHouseMetadata(profiled, config).snapshot();
            assertEquals(Set.of(), snapshot.legacyParts());
            assertEquals(Set.of(), snapshot.columnsMissingFromSomeParts());
        } finally {
            sql("DROP USER IF EXISTS " + user);
            sql("DROP SETTINGS PROFILE IF EXISTS " + user);
        }
    }

    @Test
    void sortKeyHasEachExpressionWithItsType() {
        sql(
                "CREATE TABLE {db}.e (d DateTime, id UInt64, n Nullable(Int32)) ENGINE = MergeTree"
                        + " ORDER BY (toDate(d), id, n)"
                        + " SETTINGS allow_nullable_key = 1, enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        assertEquals(
                List.of(
                        List.of("toDate(d)", "Date"),
                        List.of("id", "UInt64"),
                        List.of("n", "Nullable(Int32)")),
                metadata("e").sortKey());
    }

    @Test
    void marksCarryEachGranulesFirstKeyAsALiteral() {
        sql(
                "CREATE TABLE {db}.m (s String, f Float64, id UInt64) ENGINE = MergeTree"
                        + " ORDER BY (s, f, id)"
                        + " SETTINGS index_granularity = 2, enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        sql(
                "INSERT INTO {db}.m VALUES ('a''b', 1, 1), ('a''b', 2, 2), ('c\\\\d', nan, 3),"
                        + " ('c\\\\d', nan, 4), ('e', inf, 5), ('e', 1, 6)");
        ClickHouseMetadata metadata = metadata("m");
        List<Mark> marks = metadata.marks(metadata.activeParts(), 3);
        assertEquals(3, marks.size(), marks.toString());
        assertEquals(6, marks.stream().mapToLong(Mark::rows).sum());
        // the second granule starts at f = nan: no cut on the full key there
        assertTrue(marks.get(1).cut().isEmpty(), marks.toString());
        assertEquals(List.of("'e'", "1", "6"), marks.get(2).cut().orElseThrow());
        // on the string column alone, every granule has a cut, and each literal finds its rows
        for (Mark mark : metadata.marks(metadata.activeParts(), 1)) {
            String literal = mark.cut().orElseThrow().get(0);
            long rows =
                    connection
                            .query(
                                    "SELECT count() AS c FROM "
                                            + database
                                            + ".m WHERE s = "
                                            + literal,
                                    Map.of())
                            .get(0)
                            .getLong("c");
            assertTrue(rows > 0, literal);
        }
    }

    @Test
    void dateTimeCutsStayInOrderAcrossADaylightSavingFold() {
        sql(
                "CREATE TABLE {db}.f (t DateTime('Europe/Berlin'), id UInt64) ENGINE = MergeTree"
                        + " ORDER BY (t, id) SETTINGS index_granularity = 1,"
                        + " enable_block_number_column = 1, enable_block_offset_column = 1");
        // 02:30 CEST, then 02:10 CET: later instants, earlier wall time
        sql(
                "INSERT INTO {db}.f VALUES (toDateTime('2026-10-25 00:30:00', 'UTC'), 1),"
                        + " (toDateTime('2026-10-25 01:10:00', 'UTC'), 2)");
        ClickHouseMetadata metadata = metadata("f");
        List<Mark> marks = metadata.marks(metadata.activeParts(), 1);
        assertEquals(
                List.of(List.of("1792888200"), List.of("1792890600")),
                marks.stream().map(m -> m.cut().orElseThrow()).collect(Collectors.toList()));
    }

    @Test
    void textThatIsntValidUtf8GivesNoCut() {
        sql(
                "CREATE TABLE {db}.b (s String) ENGINE = MergeTree ORDER BY s"
                        + " SETTINGS index_granularity = 1, enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
        sql("INSERT INTO {db}.b SELECT unhex('C328') UNION ALL SELECT 'ok'");
        ClickHouseMetadata metadata = metadata("b");
        List<Mark> marks = metadata.marks(metadata.activeParts(), 1);
        assertEquals(2, marks.size());
        assertEquals(1, marks.stream().filter(m -> m.cut().isEmpty()).count(), marks.toString());
    }
}
