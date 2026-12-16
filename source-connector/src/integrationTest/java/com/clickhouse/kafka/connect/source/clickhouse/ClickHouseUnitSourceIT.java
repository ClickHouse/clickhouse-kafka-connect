package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.ConvertedRead;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ClickHouseUnitSourceIT {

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

    private ClickHouseUnitSource source(String table) {
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, table));
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
        TableInfo info = metadata.snapshot().table().orElseThrow();
        return ClickHouseUnitSource.open(
                connection,
                config,
                ReadShape.of(metadata.snapshot().columns()),
                info,
                Validated.reads(Validators.builtIn(), info.sortingKeyExpressions()));
    }

    private List<Part> parts(String table) {
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, table));
        return new ClickHouseMetadata(connection, config).activeParts();
    }

    private IntervalSet closedSet(String table) {
        IntervalSet blocks = IntervalSet.empty();
        for (Part part : parts(table)) {
            blocks = blocks.union(IntervalSet.range(part.minBlock(), part.maxBlock()));
        }
        return blocks;
    }

    private static List<Long> ids(ReadResult result) {
        return result.rows().stream()
                .map(r -> ((Number) r.values().get(0)).longValue())
                .sorted()
                .collect(Collectors.toList());
    }

    // A part counts as present once older than one second; with second-resolution timestamps on
    // both sides that takes between one and two seconds.
    private static void settle() throws InterruptedException {
        Thread.sleep(2_100);
    }

    private void orders() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("SYSTEM STOP MERGES {db}.t");
        sql("INSERT INTO {db}.t SELECT number, 'a' FROM numbers(0, 10)");
        sql("INSERT INTO {db}.t SELECT number, 'b' FROM numbers(10, 10)");
        settle();
    }

    // no row matches the key range, so only the marker rows can prove the block covered
    private ReadUnit beyondEveryKey(String table) {
        return ReadUnit.tile(
                "all",
                closedSet(table),
                List.of("id"),
                KeyRange.between(List.of("100000000"), false, List.of()),
                null);
    }

    @Test
    void mergedAwayBlocksAreReadFromTheirHoldingPartOnly() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.h (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.h SELECT number, 'a' FROM numbers(0, 10)");
        sql("INSERT INTO {db}.h SELECT number, 'b' FROM numbers(10, 10)");
        sql("INSERT INTO {db}.h SELECT number, 'c' FROM numbers(20, 10)");
        sql("OPTIMIZE TABLE {db}.h FINAL");
        settle();
        List<Part> active = parts("h");
        assertEquals(1, active.size(), active.toString());
        Part holding = active.get(0);
        assertTrue(holding.level() > 0, holding.toString());
        ReadResult result =
                source("h").read(ReadUnit.mergedAway("all", holding.name(), IntervalSet.of(2)));
        assertTrue(result.isComplete(), result.toString());
        assertEquals(List.of(10L, 11L, 12L, 13L, 14L, 15L, 16L, 17L, 18L, 19L), ids(result));
        assertTrue(result.rows().stream().allMatch(r -> r.id().block() == 2));
    }

    @Test
    void partsYoungerThanTheMarginAreNotCounted() throws InterruptedException {
        sql("CREATE TABLE {db}.y (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("SYSTEM STOP MERGES {db}.y");
        sql("INSERT INTO {db}.y SELECT number FROM numbers(10)");
        assertFalse(source("y").read(beyondEveryKey("y")).isComplete(), "read at once");
        settle();
        assertTrue(source("y").read(beyondEveryKey("y")).isComplete(), "read after the margin");
    }

    @Test
    void coverageQueryReadsNoTableRows() throws InterruptedException {
        sql("CREATE TABLE {db}.r (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("SYSTEM STOP MERGES {db}.r");
        sql("INSERT INTO {db}.r SELECT number FROM numbers(100000)");
        sql("INSERT INTO {db}.r SELECT number FROM numbers(100000, 100000)");
        settle();
        assertTrue(source("r").read(beyondEveryKey("r")).isComplete());
        sql("SYSTEM FLUSH LOGS");
        long readRows =
                connection
                        .query(
                                "SELECT read_rows FROM system.query_log WHERE type = 'QueryFinish'"
                                        + " AND query LIKE {db:String} AND query LIKE '%system.parts%'"
                                        + " ORDER BY event_time_microseconds DESC LIMIT 1",
                                Map.of("db", "%" + database + ".r%"))
                        .get(0)
                        .getLong("read_rows");
        // the key range prunes every granule; the markers come from system.parts, not the table
        assertTrue(readRows < 8_192, readRows + " rows read");
    }

    @Test
    void aForgedPlanValueStopsInsideTheAdapter() throws InterruptedException {
        orders();
        ReadUnit forged =
                ReadUnit.tile(
                        "all",
                        closedSet("t"),
                        List.of("id"),
                        KeyRange.equalTo(List.of("0) OR (1=1")),
                        null);
        assertThrows(IdentityConflictException.class, () -> source("t").read(forged));
    }

    @Test
    void tileReturnsExactlyTheRowsInItsRangeAndClosedSet() throws InterruptedException {
        orders();
        IntervalSet closed = closedSet("t");
        sql("INSERT INTO {db}.t SELECT number, 'c' FROM numbers(5, 3)"); // a later block
        ReadUnit tile =
                ReadUnit.tile(
                        "all",
                        closed,
                        List.of("id"),
                        KeyRange.between(List.of("5"), false, List.of("15")),
                        null);
        ReadResult result = source("t").read(tile);
        assertTrue(result.isComplete(), result.toString());
        assertEquals(List.of(5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L), ids(result));
    }

    // each row is converted once, after its checks, as the stream comes in
    @Test
    void rowsAreConvertedAsTheyStreamIn() throws InterruptedException {
        orders();
        List<String> converted = new java.util.ArrayList<>();
        ConvertedRead<String> result =
                source("t")
                        .read(
                                ReadUnit.tile(
                                        "all", closedSet("t"), List.of("id"), KeyRange.all(), null),
                                row -> {
                                    converted.add(row.id().toString());
                                    return "row " + row.values().get(0);
                                });
        assertTrue(result.isComplete(), result.toString());
        assertEquals(20, result.rows().size());
        assertEquals(converted.size(), result.rows().size(), "one conversion per row");
        assertTrue(result.rows().contains("row 19"), result.rows().toString());
    }

    // a conversion that fails ends the read; nothing converted before it is returned
    @Test
    void aConversionThatFailsEndsTheRead() throws InterruptedException {
        orders();
        int[] converted = {0};
        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                source("t")
                                        .read(
                                                ReadUnit.tile(
                                                        "all",
                                                        closedSet("t"),
                                                        List.of("id"),
                                                        KeyRange.all(),
                                                        null),
                                                row -> {
                                                    if (++converted[0] == 3) {
                                                        throw new IllegalStateException("row 3");
                                                    }
                                                    return row;
                                                }));
        assertEquals("row 3", failure.getMessage());
        assertEquals(3, converted[0], "the stream stopped at the failing row");
    }

    @Test
    void emptyTileIsCovered() throws InterruptedException {
        orders();
        ReadUnit tile =
                ReadUnit.tile(
                        "all",
                        closedSet("t"),
                        List.of("id"),
                        KeyRange.between(List.of("100"), false, List.of()),
                        null);
        ReadResult result = source("t").read(tile);
        assertTrue(result.isComplete(), result.toString());
        assertEquals(0, result.rows().size());
    }

    @Test
    void coverageSurvivesAMergeRightBeforeTheRead() throws InterruptedException {
        orders();
        IntervalSet closed = closedSet("t");
        sql("SYSTEM START MERGES {db}.t");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        ReadResult result =
                source("t").read(ReadUnit.tile("all", closed, List.of("id"), KeyRange.all(), null));
        assertTrue(result.isComplete(), result.toString());
        assertEquals(20, result.rows().size());
    }

    @Test
    void freshPartIsReadByName() throws InterruptedException {
        orders();
        Part part = parts("t").get(1);
        ReadResult result =
                source("t").read(ReadUnit.freshPart("all", part.name(), part.minBlock()));
        assertTrue(result.isComplete(), result.toString());
        assertEquals(10, result.rows().size());
        assertTrue(result.rows().stream().allMatch(r -> r.part().equals(part.name())));
    }

    // Merged within the last second: the old rule still counted the part, and its 0 rows (it's no
    // longer in the read's snapshot) passed as a covered, empty block.
    @Test
    void aPartReadByNameRightAfterItsMergeIsIncomplete() throws InterruptedException {
        orders();
        Part fresh = parts("t").get(1);
        sql("SYSTEM START MERGES {db}.t");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        ReadResult result =
                source("t").read(ReadUnit.freshPart("all", fresh.name(), fresh.minBlock()));
        assertFalse(result.isComplete(), result.toString());
        assertEquals(IntervalSet.of(fresh.minBlock()), result.missing());
        assertEquals(0, result.rows().size());

        Part holding = parts("t").get(0);
        sql("INSERT INTO {db}.t SELECT number, 'c' FROM numbers(20, 10)");
        settle();
        sql("OPTIMIZE TABLE {db}.t FINAL");
        ReadResult merged =
                source("t").read(ReadUnit.mergedAway("all", holding.name(), IntervalSet.of(2)));
        assertFalse(merged.isComplete(), merged.toString());
        assertEquals(0, merged.rows().size());
    }

    @Test
    void freshPartNotVisibleIsMissing() throws InterruptedException {
        orders();
        ReadResult result = source("t").read(ReadUnit.freshPart("all", "all_99_99_0", 99));
        assertFalse(result.isComplete());
        assertEquals(IntervalSet.of(99), result.missing());
    }

    @Test
    void rowsKeepTheirValues() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.v (id UInt64, n Nullable(Int32), lc LowCardinality(String),"
                        + " e String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.v VALUES (1, NULL, 'x', ''), (2, 7, 'y', 'z')");
        settle();
        ReadResult result =
                source("v")
                        .read(
                                ReadUnit.tile(
                                        "all",
                                        closedSet("v"),
                                        List.of("id"),
                                        KeyRange.all(),
                                        null));
        List<ReadRow> rows = result.rows();
        assertEquals(2, rows.size());
        ReadRow first =
                rows.stream()
                        .filter(r -> ((Number) r.values().get(0)).longValue() == 1)
                        .findFirst()
                        .orElseThrow();
        assertEquals(Arrays.asList(null, "x", ""), first.values().subList(1, 4));
    }

    @Test
    void stringKeyRangeWorks() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.k (name String, id UInt64) ENGINE = MergeTree ORDER BY name"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.k VALUES ('O''Brien', 1), ('Smith', 2), ('Adams', 3)");
        settle();
        ReadUnit tile =
                ReadUnit.tile(
                        "all",
                        closedSet("k"),
                        List.of("name"),
                        KeyRange.between(List.of("'B'"), false, List.of("'P'")),
                        null);
        ReadResult result = source("k").read(tile);
        assertEquals(
                List.of("O'Brien"),
                result.rows().stream()
                        .map(r -> (String) r.values().get(0))
                        .collect(Collectors.toList()));
    }

    @Test
    void rowIdentityComesFromBlockColumns() throws InterruptedException {
        orders();
        Part part = parts("t").get(0);
        ReadResult result =
                source("t").read(ReadUnit.freshPart("all", part.name(), part.minBlock()));
        assertEquals(
                List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                result.rows().stream()
                        .map(r -> r.id().offset())
                        .sorted()
                        .collect(Collectors.toList()));
        assertTrue(result.rows().stream().allMatch(r -> r.id().block() == part.minBlock()));
    }

    @Test
    void profileLimitsCantCutATileShort() throws InterruptedException {
        orders();
        IntervalSet closed = closedSet("t");
        String user = "capped_" + database;
        sql(
                "CREATE SETTINGS PROFILE "
                        + user
                        + " SETTINGS limit = 3, max_result_rows = 5,"
                        + " result_overflow_mode = 'break'");
        sql("CREATE USER " + user + " IDENTIFIED BY 'x' SETTINGS PROFILE '" + user + "'");
        sql("GRANT SELECT ON *.* TO " + user);
        Map<String, String> props = ClickHouseServer.props(database, "t");
        props.put(SourceConfig.USER, user);
        props.put(SourceConfig.PASSWORD, "x");
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection capped = ClickHouseConnection.open(config)) {
            ClickHouseUnitSource source =
                    ClickHouseUnitSource.open(
                            capped,
                            config,
                            ReadShape.of(
                                    new ClickHouseMetadata(capped, config).snapshot().columns()),
                            new ClickHouseMetadata(connection, config)
                                    .snapshot()
                                    .table()
                                    .orElseThrow(),
                            Validated.reads(Validators.builtIn(), List.of("id")));
            ReadUnit tile = ReadUnit.tile("all", closed, List.of("id"), KeyRange.all(), null);
            try {
                ReadResult result = source.read(tile);
                assertEquals(20, result.rows().size(), "a complete read must return every row");
            } catch (RuntimeException expected) {
                // max_result_rows now throws instead of breaking off: loud, never silent
            }
        } finally {
            sql("DROP USER IF EXISTS " + user);
            sql("DROP SETTINGS PROFILE IF EXISTS " + user);
        }
    }

    @Test
    void profileLimitClauseIsOverridden() throws InterruptedException {
        orders();
        IntervalSet closed = closedSet("t");
        String user = "limited_" + database;
        sql("CREATE SETTINGS PROFILE " + user + " SETTINGS limit = 3");
        sql("CREATE USER " + user + " IDENTIFIED BY 'x' SETTINGS PROFILE '" + user + "'");
        sql("GRANT SELECT ON *.* TO " + user);
        Map<String, String> props = ClickHouseServer.props(database, "t");
        props.put(SourceConfig.USER, user);
        props.put(SourceConfig.PASSWORD, "x");
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection limited = ClickHouseConnection.open(config)) {
            ClickHouseUnitSource source =
                    ClickHouseUnitSource.open(
                            limited,
                            config,
                            ReadShape.of(
                                    new ClickHouseMetadata(limited, config).snapshot().columns()),
                            new ClickHouseMetadata(connection, config)
                                    .snapshot()
                                    .table()
                                    .orElseThrow(),
                            Validated.reads(Validators.builtIn(), List.of("id")));
            ReadResult result =
                    source.read(ReadUnit.tile("all", closed, List.of("id"), KeyRange.all(), null));
            assertTrue(result.isComplete());
            assertEquals(20, result.rows().size());
        } finally {
            sql("DROP USER IF EXISTS " + user);
            sql("DROP SETTINGS PROFILE IF EXISTS " + user);
        }
    }

    @Test
    void freshPartWhoseRowsWereAllDeletedIsCoveredAndEmpty() throws InterruptedException {
        sql("CREATE TABLE {db}.d (id UInt64) ENGINE = MergeTree ORDER BY id" + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.d VALUES (1), (2), (3)");
        sql("DELETE FROM {db}.d WHERE 1 SETTINGS mutations_sync = 2");
        settle();
        Part part = parts("d").get(0);
        ReadResult result =
                source("d").read(ReadUnit.freshPart("all", part.name(), part.minBlock()));
        assertTrue(result.isComplete(), result.toString());
        assertEquals(0, result.rows().size());
    }

    @Test
    void closedSetsUpToTheRangeCapAreRead() throws InterruptedException {
        orders();
        long[] blocks = new long[ReadUnit.MAX_CLOSED_SET_RANGES - 2];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = 2L * i + 101; // past the table's own blocks
        }
        IntervalSet closed = IntervalSet.of(blocks).union(closedSet("t"));
        ReadResult result =
                source("t").read(ReadUnit.tile("all", closed, List.of("id"), KeyRange.all(), null));
        assertEquals(20, result.rows().size());
    }

    @Test
    void containersComeBackAsPlainValuesAndMapsAsEntries() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.c (id UInt64, a Array(Nullable(Int32)), e Enum8('x' = 1, 'y' = 2),"
                        + " ae Array(Enum8('x' = 1, 'y' = 2)), m Map(String, UInt8),"
                        + " t Tuple(k String, v Array(UInt8))) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql(
                "INSERT INTO {db}.c VALUES (1, [1, NULL], 'y', ['x', 'y'],"
                        + " map('a', 1, 'a', 2, 'b', 3), ('k', [4, 5]))");
        settle();
        List<ReadRow> rows =
                source("c")
                        .read(
                                ReadUnit.tile(
                                        "all", closedSet("c"), List.of("id"), KeyRange.all(), null))
                        .rows();
        List<Object> values = rows.get(0).values();
        assertEquals(Arrays.asList(1, null), values.get(1));
        assertEquals("y", values.get(2));
        assertEquals(List.of("x", "y"), values.get(3));
        List<?> entries = (List<?>) values.get(4);
        assertEquals(3, entries.size(), entries.toString());
        assertEquals(List.of("a", (short) 2), Arrays.asList((Object[]) entries.get(1)));
        Object[] tuple = (Object[]) values.get(5);
        assertEquals("k", tuple[0]);
        assertEquals(List.of((short) 4, (short) 5), tuple[1]);
    }

    @Test
    void invalidUtf8StopsTheReadAtAnyDepth() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.u (id UInt64, s String, a Array(String)) ENGINE = MergeTree"
                        + " ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.u VALUES (1, 'ok', ['ok'])");
        settle();
        ReadUnit all = ReadUnit.tile("all", closedSet("u"), List.of("id"), KeyRange.all(), null);
        assertEquals(1, source("u").read(all).rows().size());

        sql("INSERT INTO {db}.u VALUES (2, 'ok', [unhex('FE')])");
        settle();
        ReadUnit both = ReadUnit.tile("all", closedSet("u"), List.of("id"), KeyRange.all(), null);
        RuntimeException e = assertThrows(RuntimeException.class, () -> source("u").read(both));
        assertTrue(
                e.getMessage().contains("column a holds a value that is not valid UTF-8"),
                e.getMessage());
    }

    @Test
    void columnTypeChangedAfterStartStopsTheRead() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.d (id UInt64, ts DateTime64(3)) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.d VALUES (1, now64(3))");
        ClickHouseUnitSource source = source("d");
        settle();
        ReadUnit all = ReadUnit.tile("all", closedSet("d"), List.of("id"), KeyRange.all(), null);
        assertEquals(1, source.read(all).rows().size());

        sql("ALTER TABLE {db}.d MODIFY COLUMN ts DateTime64(6)");
        IneligibleTableException e =
                assertThrows(IneligibleTableException.class, () -> source.read(all));
        assertTrue(e.getMessage().contains("column ts"), e.getMessage());
        assertTrue(e.getMessage().contains("DateTime64(6)"), e.getMessage());
    }

    @Test
    void mapColumnsWithLowCardinalityKeysPassTheTypeCheck() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.l (id UInt64, m Map(LowCardinality(String), Nullable(Int64)))"
                        + " ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.l VALUES (1, map('a', NULL))");
        settle();
        ReadUnit all = ReadUnit.tile("all", closedSet("l"), List.of("id"), KeyRange.all(), null);
        assertEquals(1, source("l").read(all).rows().size());
    }

    @Test
    void sortKeyWithAQuotedColumnNameIsRead() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.q (`my-col` UInt32, ts DateTime, v String) ENGINE = MergeTree"
                        + " ORDER BY (`my-col`, toDate(ts))"
                        + BLOCK_SETTINGS);
        sql(
                "INSERT INTO {db}.q VALUES (1, '2026-01-01 00:00:00', 'a'), (5, now(), 'b'), (9, now(), 'c')");
        settle();
        ReadUnit tile =
                ReadUnit.tile(
                        "all",
                        closedSet("q"),
                        List.of("`my-col`"),
                        KeyRange.between(List.of("2"), false, List.of("9")),
                        null);
        List<ReadRow> rows = source("q").read(tile).rows();
        assertEquals(1, rows.size());
        assertEquals("b", rows.get(0).values().get(2));
    }

    @Test
    void serverErrorMidStreamFailsTheRead() throws InterruptedException {
        // The last row breaks the UTF-8 guard, so the server throws after it has already streamed
        // many blocks of good rows: the read must fail, never return a short result.
        sql(
                "CREATE TABLE {db}.big (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS);
        sql(
                "INSERT INTO {db}.big SELECT number, if(number = 999999, unhex('FF'), 'ok')"
                        + " FROM numbers(1000000)");
        settle();
        String user = "streamer_" + database;
        sql("CREATE SETTINGS PROFILE " + user + " SETTINGS max_block_size = 8192, max_threads = 1");
        sql("CREATE USER " + user + " IDENTIFIED BY 'x' SETTINGS PROFILE '" + user + "'");
        sql("GRANT SELECT ON *.* TO " + user);
        Map<String, String> props = ClickHouseServer.props(database, "big");
        props.put(SourceConfig.USER, user);
        props.put(SourceConfig.PASSWORD, "x");
        SourceConfig config = new SourceConfig(props);
        try (ClickHouseConnection streamer = ClickHouseConnection.open(config)) {
            ClickHouseUnitSource source =
                    ClickHouseUnitSource.open(
                            streamer,
                            config,
                            ReadShape.of(
                                    new ClickHouseMetadata(streamer, config).snapshot().columns()),
                            new ClickHouseMetadata(connection, config)
                                    .snapshot()
                                    .table()
                                    .orElseThrow(),
                            Validated.reads(Validators.builtIn(), List.of("id")));
            ReadUnit tile =
                    ReadUnit.tile("all", closedSet("big"), List.of("id"), KeyRange.all(), null);
            // wait_end_of_query: the server finishes the query before it sends the result, so
            // an error part-way through arrives as its own coded exception, not as a broken body
            java.util.concurrent.atomic.AtomicInteger attempts =
                    new java.util.concurrent.atomic.AtomicInteger();
            RuntimeException e =
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    com.clickhouse.kafka.connect.source.util.ReadRetries
                                            .<ReadResult>executor(
                                                    -1,
                                                    com.clickhouse.kafka.connect.source.error
                                                            .SourceConnectorException.class)
                                            .get(
                                                    () -> {
                                                        attempts.incrementAndGet();
                                                        return source.read(tile);
                                                    }));
            // deterministic: retrying would fail forever with -1, so it must not be retried
            assertEquals(1, attempts.get());
            com.clickhouse.client.api.ServerException server =
                    assertInstanceOf(com.clickhouse.client.api.ServerException.class, e);
            assertEquals(395, server.getCode()); // FUNCTION_THROW_IF_VALUE_IS_NON_ZERO
            assertTrue(
                    server.getMessage().contains("column s holds a value that is not valid UTF-8"),
                    server.getMessage());
        } finally {
            sql("DROP USER IF EXISTS " + user);
            sql("DROP SETTINGS PROFILE IF EXISTS " + user);
        }
    }

    @Test
    void sortKeyWithAnOperatorSelectsTheRightRows() throws InterruptedException {
        sql(
                "CREATE TABLE {db}.n (tenant UInt8, archived UInt8) ENGINE = MergeTree"
                        + " ORDER BY (tenant, NOT archived)"
                        + BLOCK_SETTINGS);
        sql("INSERT INTO {db}.n VALUES (1, 0), (1, 1), (2, 0)");
        settle();
        // keys in order: (1, 0), (1, 1), (2, 1); the range [(1, 0), (2)) holds the first two
        ReadUnit tile =
                ReadUnit.tile(
                        "all",
                        closedSet("n"),
                        List.of("tenant", "NOT archived"),
                        KeyRange.between(List.of("1", "0"), false, List.of("2")),
                        null);
        assertEquals(2, source("n").read(tile).rows().size());
    }
}
