package com.clickhouse.kafka.connect.source.task.unit.slot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseConnection;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseMetadata;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseServer;
import com.clickhouse.kafka.connect.source.clickhouse.ClickHouseUnitSource;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import com.clickhouse.kafka.connect.source.validation.Validated;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A huge block cut into key slices from its part's marks on 25.8: every slice holds at most W rows
 * and the slices give every row of the block once, read from its fresh part or, after a merge mid
 * slices, from the part holding it.
 */
class KeySlicesIT {

    private static final long W = 100_000;
    private static final long ROWS = 300_000;
    private static final String TABLE_SQL =
            "CREATE TABLE {db}.t (id UInt64, tenant Nullable(UInt32), note String)"
                    + " ENGINE = MergeTree ORDER BY (id, tenant) SETTINGS"
                    + " enable_block_number_column = 1, enable_block_offset_column = 1,"
                    + " allow_nullable_key = 1";

    private ClickHouseConnection connection;
    private String database;
    private SourceConfig config;

    @BeforeEach
    void createTable() throws InterruptedException {
        connection = ClickHouseServer.connect();
        database = ClickHouseServer.newDatabase(connection);
        config = new SourceConfig(ClickHouseServer.props(database, "t"));
        sql(TABLE_SQL);
        sql("SYSTEM STOP MERGES {db}.t");
        // one insert of 300,000 rows: one block, one fresh part
        sql(
                "INSERT INTO {db}.t SELECT number, number % 7, toString(number)"
                        + " FROM numbers(0, "
                        + ROWS
                        + ")");
        settle();
    }

    @AfterEach
    void dropDatabase() {
        connection.execute("DROP DATABASE IF EXISTS " + database);
        connection.close();
    }

    private void sql(String statement) {
        connection.execute(statement.replace("{db}", database));
    }

    // a part counts as present once older than one second
    private static void settle() throws InterruptedException {
        Thread.sleep(2_100);
    }

    private ClickHouseMetadata metadata() {
        return new ClickHouseMetadata(connection, config);
    }

    private ClickHouseUnitSource source() {
        ClickHouseMetadata metadata = metadata();
        TableInfo info = metadata.snapshot().table().orElseThrow();
        return ClickHouseUnitSource.open(
                connection,
                config,
                ReadShape.of(metadata.snapshot().columns()),
                info,
                Validated.reads(Validators.builtIn(), info.sortingKeyExpressions()));
    }

    private Part onlyPart() {
        List<Part> parts = metadata().activeParts();
        assertEquals(1, parts.size(), parts.toString());
        return parts.get(0);
    }

    private Plan slicePlan(Part fresh) {
        List<List<String>> sortKey = metadata().sortKey();
        List<List<String>> keyColumns = sortKey.subList(0, TilePlanner.keyPrefix(sortKey));
        return new KeySlicer(W)
                .slices(fresh, keyColumns, metadata().marks(List.of(fresh), keyColumns.size()))
                .orElseThrow();
    }

    private static ReadUnit slice(Plan plan, int number, Part from, long block) {
        PlanUnit unit = plan.units().get(number);
        return ReadUnit.keySlice(
                from.partitionId(),
                from.name(),
                block,
                List.of("id"),
                unit.range(),
                unit.extraPredicate().orElse(null));
    }

    // every id read, how many times
    private static void count(Map<Long, Integer> seen, ReadResult result) {
        for (ReadRow row : result.rows()) {
            seen.merge(((Number) row.values().get(0)).longValue(), 1, Integer::sum);
        }
    }

    private static void assertEveryRowOnce(Map<Long, Integer> seen) {
        assertEquals(ROWS, seen.size(), "rows of the block read");
        assertTrue(seen.values().stream().allMatch(n -> n == 1), "a row read twice");
        for (long id = 0; id < ROWS; id++) {
            assertTrue(seen.containsKey(id), "row " + id + " missing");
        }
    }

    @Test
    void aBlockOfThreeHundredThousandRowsIsReadInSlicesOfAtMostW() {
        Part fresh = onlyPart();
        assertTrue(fresh.isFresh() && fresh.rows() == ROWS, fresh.toString());
        Plan plan = slicePlan(fresh);
        assertTrue(plan.units().size() >= 3, plan.units().toString());
        assertEquals(IntervalSet.of(fresh.minBlock()), plan.closedSet());
        Map<Long, Integer> seen = new HashMap<>();
        ClickHouseUnitSource source = source();
        for (int i = 0; i < plan.units().size(); i++) {
            ReadResult result = source.read(slice(plan, i, fresh, fresh.minBlock()));
            assertTrue(result.isComplete(), result.toString());
            assertTrue(result.rows().size() <= W, i + ": " + result);
            count(seen, result);
        }
        assertEveryRowOnce(seen);
        System.out.println(
                "KeySlicesIT: " + ROWS + " rows in " + plan.units().size() + " slices at W = " + W);
    }

    // the part merges after the first slice: a read by its old name is incomplete, and the rest,
    // read from the holding part by block number and key range, still give every row once
    @Test
    void aMergeMidSlicesMovesTheRestToTheHoldingPart() throws InterruptedException {
        Part fresh = onlyPart();
        long block = fresh.minBlock();
        Plan plan = slicePlan(fresh);
        Map<Long, Integer> seen = new HashMap<>();
        ClickHouseUnitSource source = source();
        ReadResult first = source.read(slice(plan, 0, fresh, block));
        assertTrue(first.isComplete(), first.toString());
        count(seen, first);

        sql("INSERT INTO {db}.t SELECT number, 1, 'other' FROM numbers(" + ROWS + ", 1000)");
        sql("SYSTEM START MERGES {db}.t");
        sql("OPTIMIZE TABLE {db}.t FINAL");
        settle();
        Part holding = onlyPart();
        assertFalse(holding.isFresh(), holding.toString());
        assertTrue(holding.minBlock() <= block && block <= holding.maxBlock(), holding.toString());

        ReadResult byOldName = source.read(slice(plan, 1, fresh, block));
        assertFalse(byOldName.isComplete(), "the fresh part went away: " + byOldName);
        for (int i = 1; i < plan.units().size(); i++) {
            ReadResult result = source.read(slice(plan, i, holding, block));
            assertTrue(result.isComplete(), result.toString());
            assertTrue(result.rows().stream().allMatch(r -> r.id().block() == block));
            count(seen, result);
        }
        assertEveryRowOnce(seen);
    }
}
