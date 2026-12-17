package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnitKindsTest;
import java.util.List;
import org.junit.jupiter.api.Test;

class UnitQueryTest {

    private static final List<Column> COLUMNS =
            List.of(
                    new Column("tenant", "UInt32", "", "", true),
                    new Column("ts", "DateTime", "", "", true),
                    new Column("kind", "Enum8('a' = 1, 'b' = 2)", "", "", false),
                    new Column("total", "UInt64", "MATERIALIZED", "1", false),
                    new Column("label", "String", "ALIAS", "'x'", false),
                    new Column("note", "String", "DEFAULT", "''", false));

    private static final CheckedQuery QUERY =
            CheckedQuery.of("shop", "orders", ReadShape.of(COLUMNS), List.of("tenant", "ts"));

    private static ReadUnit tile(KeyRange range) {
        return ReadUnit.tile(
                "202610", IntervalSet.parse("1-65,67,70-71"), List.of("tenant", "ts"), range, null);
    }

    // a part merged away just before the query may be missing from its snapshot: 0 rows, not proof
    @Test
    void aPartReadByNameCountsOnlyWhileItIsActive() {
        UnitQuery query =
                UnitQuery.of("shop", "orders", ReadShape.of(COLUMNS), List.of("tenant", "ts"));
        for (ReadUnit unit :
                List.of(
                        ReadUnit.freshPart("202610", "202610_9_9_0", 9),
                        ReadUnit.mergedAway("202610", "202610_1_9_1", IntervalSet.of(3)),
                        ReadUnit.keySlice(
                                "202610",
                                "202610_9_9_0",
                                9,
                                List.of("tenant"),
                                KeyRange.between(List.of("7"), false, List.of()),
                                null))) {
            String marker = markerOf(query.statement(unit).sql());
            assertTrue(marker.endsWith(" AND __parts.active"), marker);
            assertFalse(marker.contains("remove_time"), marker);
        }
        String tileMarker = markerOf(query.statement(tile(KeyRange.all())).sql());
        assertTrue(tileMarker.contains("__parts.remove_time >= now() - 1"), tileMarker);
    }

    // a catch-up tile reads only the parts holding its closed set, and counts them as a read by
    // name does: a merged-away hinted part leaves the read incomplete instead of empty
    @Test
    void aHintedTileReadsAndCountsOnlyItsPartsWhileTheyAreActive() {
        UnitQuery query =
                UnitQuery.of("shop", "orders", ReadShape.of(COLUMNS), List.of("tenant", "ts"));
        UnitQuery.Statement statement =
                query.statement(
                        ReadUnit.hintedTile(
                                "202610",
                                IntervalSet.parse("70-71"),
                                List.of("tenant"),
                                KeyRange.all(),
                                null,
                                List.of("202610_70_71_1")));
        String sql = statement.sql();
        String data = sql.substring(0, sql.indexOf(" UNION ALL "));
        assertTrue(data.contains(" AND _part IN {parts:Array(String)}"), data);
        assertTrue(data.contains("_block_number BETWEEN 70 AND 71"), data);
        String marker = markerOf(sql);
        assertTrue(marker.contains("__parts.name IN {parts:Array(String)}"), marker);
        assertTrue(marker.endsWith(" AND __parts.active"), marker);
        assertEquals(List.of("202610_70_71_1"), statement.params().get("parts"));
    }

    private static String markerOf(String sql) {
        return sql.substring(sql.indexOf(" FROM system.parts"));
    }

    @Test
    void textColumnsStopTheReadOnInvalidUtf8() {
        UnitQuery query =
                UnitQuery.of(
                        "shop",
                        "orders",
                        ReadShape.of(
                                List.of(
                                        new Column("id", "UInt64", "", "", true),
                                        new Column("s", "Nullable(String)", "", "", false),
                                        new Column("it's", "Array(FixedString(2))", "", "", false),
                                        new Column("m", "Map(String, UInt8)", "", "", false))),
                        List.of("tenant", "ts"));
        String sql = query.statement(tile(KeyRange.all())).sql();
        assertTrue(sql.contains("isValidUTF8(toString(`s`))"), sql);
        assertTrue(sql.contains("'column it\\'s holds a value that is not valid UTF-8"), sql);
        assertTrue(sql.contains("isValidUTF8(toString(`m`)), 1) AS UInt8), 'column m holds"), sql);
        assertTrue(sql.contains("arrayZip(mapKeys(`m`), mapValues(`m`)), arrayZip("), sql);
        assertFalse(sql.contains("toString(`id`)"), sql);
        assertFalse(sql.substring(sql.indexOf("UNION ALL")).contains("isValidUTF8"), sql);
    }

    @Test
    void keyExpressionsAreParenthesized() {
        // NOT binds looser than >=: bare, "NOT archived >= 0" would mean NOT (archived >= 0)
        UnitQuery query =
                UnitQuery.of(
                        "d",
                        "t",
                        ReadShape.of(List.of(new Column("tenant", "UInt8", "", "", true))),
                        List.of("tenant", "NOT archived"));
        ReadUnit unit =
                ReadUnit.tile(
                        "all",
                        IntervalSet.of(1),
                        List.of("tenant", "NOT archived"),
                        KeyRange.between(List.of("1", "0"), false, List.of("2")),
                        null);
        String sql = query.statement(unit).sql();
        assertTrue(sql.contains("((tenant) = 1 AND (NOT archived) >= 0)"), sql);
        assertTrue(sql.contains("(tenant) < 2"), sql);
        ReadUnit equal =
                ReadUnit.tile(
                        "all",
                        IntervalSet.of(1),
                        List.of("tenant", "NOT archived"),
                        KeyRange.equalTo(List.of("1", "0")),
                        null);
        assertTrue(query.statement(equal).sql().contains("((tenant) = 1 AND (NOT archived) = 0)"));
    }

    @Test
    void planKeyThatIsAPrefixOfTheSortKeyIsAccepted() {
        ReadUnit unit =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("tenant"),
                        KeyRange.between(List.of("7"), false, List.of("9")),
                        null);
        String sql = QUERY.statement(unit).sql();
        assertTrue(sql.contains("(tenant) >= 7 AND (tenant) < 9"), sql);
    }

    @Test
    void planKeyThatIsntTheSortKeyIsAnIdentityConflict() {
        for (List<String> key :
                List.of(
                        List.of("ts"),
                        List.of("tenant", "ts", "kind"),
                        List.of("tenant", "other"))) {
            ReadUnit unit = ReadUnit.tile("202610", IntervalSet.of(1), key, KeyRange.all(), null);
            assertThrows(
                    IdentityConflictException.class, () -> QUERY.statement(unit), key.toString());
        }
    }

    @Test
    void edgePredicateOnAForgedKeyIsRefused() {
        // the plan's key and edge both come from the offsets topic
        ReadUnit forged =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("tenant) OR (1"),
                        KeyRange.all(),
                        "isNull(tenant) OR (1)");
        assertThrows(IdentityConflictException.class, () -> QUERY.statement(forged));
    }

    @Test
    void resultColumnsOutOfOrderAreRefused() {
        List<ClickHouseColumn> header =
                List.of(
                        ClickHouseColumn.of("ts", "DateTime"),
                        ClickHouseColumn.of("tenant", "UInt32"),
                        ClickHouseColumn.of("kind", "Enum8('a' = 1, 'b' = 2)"),
                        ClickHouseColumn.of("note", "String"));
        IneligibleTableException e =
                assertThrows(
                        IneligibleTableException.class,
                        () -> QUERY.requireTypesAsAtTaskStart(header));
        assertTrue(e.getMessage().contains("result column 1 is ts, not tenant"), e.getMessage());
    }

    @Test
    void missingResultColumnIsRefused() {
        List<ClickHouseColumn> header =
                List.of(
                        ClickHouseColumn.of("tenant", "UInt32"),
                        ClickHouseColumn.of("ts", "DateTime"));
        assertThrows(IneligibleTableException.class, () -> QUERY.requireTypesAsAtTaskStart(header));
    }

    @Test
    void resultTypesAsAtTaskStartPass() {
        QUERY.requireTypesAsAtTaskStart(
                List.of(
                        ClickHouseColumn.of("tenant", "UInt32"),
                        ClickHouseColumn.of("ts", "DateTime"),
                        ClickHouseColumn.of("kind", "Enum8('a' = 1, 'b' = 2)"),
                        ClickHouseColumn.of("note", "String"),
                        ClickHouseColumn.of("__p", "String")));
    }

    @Test
    void everyUnitKindHasAQuery() {
        for (ReadUnit.Kind kind : ReadUnit.Kind.values()) {
            ReadUnit unit = ReadUnitKindsTest.unitOf(kind, "202610");
            assertEquals(kind, unit.kind(), "a new kind needs a case here and in UnitQuery");
            assertTrue(QUERY.statement(unit).sql().contains(" UNION ALL "));
        }
    }

    @Test
    void mapColumnsAreReadAsEntries() {
        UnitQuery query =
                UnitQuery.of(
                        "shop",
                        "orders",
                        ReadShape.of(
                                List.of(
                                        new Column("id", "UInt64", "", "", true),
                                        new Column("tags", "Map(String, UInt8)", "", "", false))),
                        List.of("tenant", "ts"));
        String sql = query.statement(tile(KeyRange.all())).sql();
        assertTrue(sql.contains("arrayZip(mapKeys(`tags`), mapValues(`tags`))) AS `tags`"), sql);
        assertTrue(
                sql.contains(
                        "arrayZip(mapKeys(defaultValueOfTypeName({t1:String})),"
                                + " mapValues(defaultValueOfTypeName({t1:String}))) AS `tags`"),
                sql);
        assertTrue(sql.contains("SELECT `id`, "), sql);
    }

    @Test
    void tileQueryFiltersPartitionBlocksAndKeyRange() {
        UnitQuery.Statement statement = QUERY.statement(tile(KeyRange.all()));
        String sql = statement.sql();
        assertTrue(sql.contains("FROM {db:Identifier}.{table:Identifier}"), sql);
        assertTrue(sql.contains("_partition_id = {p:String}"), sql);
        assertEquals("shop", statement.params().get("db"));
        assertEquals("orders", statement.params().get("table"));
        assertEquals("202610", statement.params().get("p"));
        assertTrue(sql.contains(" UNION ALL SELECT "), sql);
        assertTrue(
                sql.contains("FROM system.parts AS __parts WHERE __parts.database = {db:String}"),
                sql);
    }

    @Test
    void closedSetBecomesBlockRanges() {
        String sql = QUERY.statement(tile(KeyRange.all())).sql();
        assertTrue(
                sql.contains(
                        "(_block_number BETWEEN 1 AND 65 OR _block_number = 67"
                                + " OR _block_number BETWEEN 70 AND 71)"),
                sql);
    }

    @Test
    void compoundKeyIsWrittenColumnByColumn() {
        KeyRange range =
                KeyRange.between(List.of("7", "'2026-10-01 08:26:54'"), false, List.of("12"));
        String sql = QUERY.statement(tile(range)).sql();
        assertTrue(
                sql.contains(
                        "((tenant) > 7 OR ((tenant) = 7 AND (ts) >= '2026-10-01 08:26:54'))"
                                + " AND (tenant) < 12"),
                sql);
    }

    @Test
    void predicateUsesTheStoredLiteralsVerbatim() {
        KeyRange range = KeyRange.equalTo(List.of("'O\\'Brien'"));
        String sql = QUERY.statement(tile(range)).sql();
        assertTrue(sql.contains("(tenant) = 'O\\'Brien'"), sql);
    }

    @Test
    void freshPartQueryReadsThePartByName() {
        UnitQuery.Statement statement =
                QUERY.statement(ReadUnit.freshPart("202611", "202611_42_42_0", 42));
        assertTrue(statement.sql().contains("_part = {part:String}"), statement.sql());
        assertEquals("202611_42_42_0", statement.params().get("part"));
    }

    @Test
    void onlyStoredColumnsAreSelected() {
        String sql = QUERY.statement(tile(KeyRange.all())).sql();
        assertTrue(sql.startsWith("SELECT `tenant`, `ts`, `kind`, if(throwIf("), sql);
        assertTrue(sql.contains(", `note`, `note`) AS `note`, toString(_partition_id)"), sql);
        assertFalse(sql.contains("`total`"), sql);
        assertFalse(sql.contains("`label`"), sql);
        assertEquals(List.of("tenant", "ts", "kind", "note"), QUERY.columnNames());
    }

    @Test
    void markerRowsTakeTheirTypesAsParameters() {
        UnitQuery.Statement statement = QUERY.statement(tile(KeyRange.all()));
        assertTrue(statement.sql().contains("defaultValueOfTypeName({t2:String}) AS `kind`"));
        assertEquals("Enum8('a' = 1, 'b' = 2)", statement.params().get("t2"));
    }

    @Test
    void columnNamesAreQuoted() {
        UnitQuery query =
                UnitQuery.of(
                        "d",
                        "t",
                        ReadShape.of(List.of(new Column("we`ird", "String", "", "", false))),
                        List.of());
        String sql = query.statement(ReadUnit.freshPart("all", "all_1_1_0", 1)).sql();
        assertTrue(sql.contains(", `we\\`ird`, `we\\`ird`) AS `we\\`ird`, "), sql);
    }

    @Test
    void extraPredicateIsAdded() {
        ReadUnit unit =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("tenant"),
                        KeyRange.all(),
                        "isNull(tenant)");
        assertTrue(QUERY.statement(unit).sql().contains(" AND (isNull(tenant))"));
    }

    @Test
    void markerRowsCantBeShadowedByTableColumns() {
        UnitQuery query =
                UnitQuery.of(
                        "d",
                        "t",
                        ReadShape.of(
                                List.of(
                                        new Column("name", "String", "", "", true),
                                        new Column("active", "UInt8", "", "", false))),
                        List.of("name"));
        String sql =
                query.statement(
                                ReadUnit.tile(
                                        "all",
                                        IntervalSet.of(1),
                                        List.of("name"),
                                        KeyRange.all(),
                                        null))
                        .sql();
        assertTrue(sql.contains("__parts.name,"), sql);
        assertTrue(sql.contains("(__parts.active OR "), sql);
    }

    @Test
    void freshPartGetsAMarkerRowForItsOwnPart() {
        String sql = QUERY.statement(ReadUnit.freshPart("202611", "202611_42_42_0", 42)).sql();
        assertTrue(sql.contains(" UNION ALL SELECT "), sql);
        assertTrue(sql.contains("__parts.name = {part:String}"), sql);
    }

    @Test
    void keyLiteralsThatArentPlainValuesAreRefused() {
        for (String literal :
                List.of("1); DROP TABLE x; --", "'a' OR 1=1", "now()", "'unterminated")) {
            KeyRange range = KeyRange.between(List.of(literal), false, List.of());
            assertThrows(
                    IdentityConflictException.class, () -> QUERY.statement(tile(range)), literal);
        }
    }

    @Test
    void plainKeyLiteralsAreAccepted() {
        for (String literal : List.of("7", "-3.5", "1e3", "'O\\'Brien'", "'2026-10-01 08:26:54'")) {
            QUERY.statement(tile(KeyRange.between(List.of(literal), false, List.of())));
        }
    }

    @Test
    void moreKeyValuesThanKeyColumnsAreRefused() {
        KeyRange range = KeyRange.between(List.of("1", "2", "3"), false, List.of());
        assertThrows(IdentityConflictException.class, () -> QUERY.statement(tile(range)));
    }

    @Test
    void onlyNullAndNanEdgePredicatesAreAccepted() {
        ReadUnit nulls =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("tenant"),
                        KeyRange.all(),
                        "isNull(tenant)");
        ReadUnit nans =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("tenant"),
                        KeyRange.all(),
                        "isNaN(tenant)");
        QUERY.statement(nulls);
        QUERY.statement(nans);
        for (String predicate :
                List.of("1 = 1", "isNull(other)", "isNull(tenant) OR 1", "sleep(3)")) {
            ReadUnit unit =
                    ReadUnit.tile(
                            "202610",
                            IntervalSet.of(1),
                            List.of("tenant"),
                            KeyRange.all(),
                            predicate);
            assertThrows(IdentityConflictException.class, () -> QUERY.statement(unit), predicate);
        }
    }

    @Test
    void closedSetsOverTheRangeCapAreRefused() {
        long[] blocks = new long[ReadUnit.MAX_CLOSED_SET_RANGES + 1];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = 2L * i;
        }
        ReadUnit unit =
                ReadUnit.tile(
                        "all", IntervalSet.of(blocks), List.of("tenant"), KeyRange.all(), null);
        assertThrows(IdentityConflictException.class, () -> QUERY.statement(unit));
    }
}
