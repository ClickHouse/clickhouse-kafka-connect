package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.plan.Backlog;
import com.clickhouse.kafka.connect.source.plan.CatchUpPlanner;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Catch-up rounds against ClickHouse 25.8: the backlog as {@code system.parts} shows it, and a
 * round's tiles read only from the parts that hold its closed set.
 */
class CatchUpReadsIT {

    private static final String BLOCK_SETTINGS =
            " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    private static final List<List<String>> ID = List.of(List.of("id", "UInt64"));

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

    private long count(String query) {
        return connection
                .query("SELECT (" + query.replace("{db}", database) + ") AS n", Map.of())
                .get(0)
                .getLong("n");
    }

    private ClickHouseMetadata metadata() {
        return new ClickHouseMetadata(
                connection, new SourceConfig(ClickHouseServer.props(database, "t")));
    }

    private ClickHouseUnitSource source() {
        SourceConfig config = new SourceConfig(ClickHouseServer.props(database, "t"));
        ClickHouseMetadata metadata = new ClickHouseMetadata(connection, config);
        TableInfo info = metadata.snapshot().table().orElseThrow();
        return ClickHouseUnitSource.open(
                connection,
                config,
                ReadShape.of(metadata.snapshot().columns()),
                info,
                Validated.reads(Validators.builtIn(), info.sortingKeyExpressions()));
    }

    // one insert per block, each of `rows` rows with keys spread over the whole key range
    private void table(int inserts, long rows) {
        sql(
                "CREATE TABLE {db}.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id"
                        + BLOCK_SETTINGS
                        + ", index_granularity = 256");
        sql("SYSTEM STOP MERGES {db}.t");
        for (int i = 0; i < inserts; i++) {
            sql(
                    "INSERT INTO {db}.t SELECT number * "
                            + inserts
                            + " + "
                            + i
                            + ", 'x' FROM numbers("
                            + rows
                            + ")");
        }
    }

    // A part counts as present once older than one second; with second-resolution timestamps on
    // both sides that takes between one and two seconds.
    private static void settle() throws InterruptedException {
        Thread.sleep(2_100);
    }

    // the slots delivered every block up to `last`
    private static List<SlotProgress> deliveredUpTo(long last) {
        List<SlotProgress> slots = new ArrayList<>();
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            SlotProgress progress = SlotProgress.empty("all", slot);
            for (long b = 1; b <= last; b++) {
                if (Slots.slotOf(b) == slot) {
                    progress = progress.withBlock(b, IntervalSet.empty());
                }
            }
            slots.add(progress);
        }
        return slots;
    }

    private static ReadUnit hinted(Plan round, PlanUnit unit, List<Part> parts) {
        List<String> names = new ArrayList<>();
        for (Part part : parts) {
            if (!round.closedSet()
                    .intersect(IntervalSet.range(part.minBlock(), part.maxBlock()))
                    .isEmpty()) {
                names.add(part.name());
            }
        }
        return ReadUnit.hintedTile(
                round.partition(),
                round.closedSet(),
                List.of("id"),
                unit.range(),
                unit.extraPredicate().orElse(null),
                names);
    }

    // the backlog of fresh parts and of a part merged from them, counted as the table holds it,
    // then read as a round: every row of its blocks once, no other row
    @Test
    void aBacklogIsCountedFromSystemPartsAndReadWholeAsARound() throws InterruptedException {
        table(70, 1_000);
        sql("SYSTEM START MERGES {db}.t");
        // blocks 1-70 merged into one part; 71-100 stay fresh
        sql("OPTIMIZE TABLE {db}.t PARTITION ID 'all' FINAL");
        sql("SYSTEM STOP MERGES {db}.t");
        for (int i = 70; i < 100; i++) {
            sql("INSERT INTO {db}.t SELECT number * 100 + " + i + ", 'y' FROM numbers(1000)");
        }
        settle();
        List<Part> parts = metadata().activeParts();
        assertEquals(31, parts.size(), parts.toString());
        Backlog backlog =
                Backlog.of(parts, p -> IntervalSet.empty(), p -> deliveredUpTo(20)).get("all");
        assertEquals(
                count("SELECT uniqExact(_block_number) FROM {db}.t WHERE _block_number > 20"),
                backlog.blocks());
        assertEquals(count("SELECT count() FROM {db}.t WHERE _block_number > 20"), backlog.rows());
        assertFalse(
                new CatchUpPlanner(64, 1, 10_000)
                        .due(
                                Backlog.of(parts, p -> IntervalSet.empty(), p -> deliveredUpTo(40))
                                        .get("all")));
        CatchUpPlanner planner = new CatchUpPlanner(64, 50_000, 10_000);
        assertTrue(planner.due(backlog));
        ClickHouseMetadata metadata = metadata();
        Plan round = planner.plan(backlog, 1, ID, asked -> metadata.marks(asked, 1)).orElseThrow();
        assertEquals(IntervalSet.range(21, 100), round.closedSet());
        assertTrue(round.units().size() > 1 && round.units().size() <= Plan.MAX_ROUND_UNITS);
        ClickHouseUnitSource source = source();
        Set<RowId> seen = new HashSet<>();
        long rows = 0;
        for (PlanUnit unit : round.units()) {
            ReadResult result = source.read(hinted(round, unit, parts));
            assertTrue(result.isComplete(), result.toString());
            assertTrue(result.rows().size() <= 10_000, unit + ": " + result);
            for (ReadRow row : result.rows()) {
                assertTrue(seen.add(row.id()), "read twice: " + row.id());
                assertTrue(row.id().block() > 20, row.id().toString());
            }
            rows += result.rows().size();
        }
        assertEquals(count("SELECT count() FROM {db}.t WHERE _block_number > 20"), rows);
    }

    // ClickHouse prunes no part on a block filter; named parts it does
    @Test
    void aHintedTileReadsOnlyTheNamedParts() throws InterruptedException {
        table(1, 500_000);
        sql("INSERT INTO {db}.t SELECT 10000000 + number, 'y' FROM numbers(1000)");
        settle();
        List<Part> parts = metadata().activeParts();
        Part fresh = parts.stream().filter(p -> p.minBlock() == 2).findFirst().orElseThrow();
        ReadUnit unit =
                ReadUnit.hintedTile(
                        "all",
                        IntervalSet.of(2),
                        List.of("id"),
                        KeyRange.all(),
                        null,
                        List.of(fresh.name()));
        ReadResult result = source().read(unit);
        assertTrue(result.isComplete(), result.toString());
        assertEquals(1_000, result.rows().size());
        sql("SYSTEM FLUSH LOGS");
        long read =
                count(
                        "SELECT read_rows FROM system.query_log WHERE type = 'QueryFinish'"
                                + " AND has(tables, '{db}.t') AND query LIKE '%_part IN %'"
                                + " ORDER BY event_time_microseconds DESC LIMIT 1");
        assertTrue(read < 10_000, read + " rows read for 1,000");
    }

    // the named parts were merged before the read: it proves nothing, and the parts named after
    // the merge prove it all
    @Test
    void aHintedTileWhosePartsMergedIsIncompleteUntilNamedAgain() throws InterruptedException {
        table(3, 1_000);
        settle();
        List<String> before =
                metadata().activeParts().stream().map(Part::name).collect(Collectors.toList());
        sql("SYSTEM START MERGES {db}.t");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        settle();
        ClickHouseUnitSource source = source();
        ReadResult stale =
                source.read(
                        ReadUnit.hintedTile(
                                "all",
                                IntervalSet.range(1, 3),
                                List.of("id"),
                                KeyRange.all(),
                                null,
                                before));
        assertFalse(stale.isComplete(), stale.toString());
        List<String> after =
                metadata().activeParts().stream().map(Part::name).collect(Collectors.toList());
        ReadResult fresh =
                source.read(
                        ReadUnit.hintedTile(
                                "all",
                                IntervalSet.range(1, 3),
                                List.of("id"),
                                KeyRange.all(),
                                null,
                                after));
        assertTrue(fresh.isComplete(), fresh.toString());
        assertEquals(3_000, fresh.rows().size());
    }
}
