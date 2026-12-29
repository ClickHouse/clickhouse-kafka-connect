package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.Golden;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** The exact SQL of a fixed set of units: a refactor of the query must not change it. */
class UnitQuerySqlGoldenTest {

    private static final List<Column> ORDERS =
            List.of(
                    new Column("tenant", "UInt32", "", "", true),
                    new Column("ts", "DateTime", "", "", true),
                    new Column("kind", "Enum8('a' = 1, 'b' = 2)", "", "", false),
                    new Column("total", "UInt64", "MATERIALIZED", "1", false),
                    new Column("label", "String", "ALIAS", "'x'", false),
                    new Column("note", "String", "DEFAULT", "''", false));

    private static String sql(UnitQuery query, ReadUnit unit) {
        UnitQuery.Statement statement = query.statement(unit);
        return statement.sql() + "\nparams " + new TreeMap<>(statement.params()) + "\n";
    }

    @Test
    void unitSqlIsUnchanged() {
        UnitQuery orders =
                UnitQuery.of("shop", "orders", ReadShape.of(ORDERS), List.of("tenant", "ts"));
        StringBuilder out = new StringBuilder();
        out.append("-- tile with a compound range\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.tile(
                                        "202610",
                                        IntervalSet.parse("1-65,67,70-71"),
                                        List.of("tenant", "ts"),
                                        KeyRange.between(
                                                List.of("7", "'2026-10-01 08:26:54'"),
                                                false,
                                                List.of("12")),
                                        null)));
        out.append("-- tile with an equal key and an edge predicate\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.tile(
                                        "202610",
                                        IntervalSet.of(1),
                                        List.of("tenant"),
                                        KeyRange.equalTo(List.of("'O\\'Brien'")),
                                        "isNull(tenant)")));
        out.append("-- catch-up tile, read from the parts holding its closed set\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.hintedTile(
                                        "202610",
                                        IntervalSet.parse("70-71,90"),
                                        List.of("tenant"),
                                        KeyRange.between(List.of("7"), false, List.of("12")),
                                        null,
                                        List.of("202610_70_71_1", "202610_90_90_0"))));
        out.append("-- fresh part\n")
                .append(sql(orders, ReadUnit.freshPart("202611", "202611_42_42_0", 42)));
        out.append("-- merged-away blocks, from their holding part\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.mergedAway(
                                        "202611",
                                        "202611_40_45_1",
                                        IntervalSet.parse("41,43-44"))));
        out.append("-- key slice of a huge block, from the part holding it now\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.keySlice(
                                        "202611",
                                        "202611_40_45_1",
                                        42,
                                        List.of("tenant", "ts"),
                                        KeyRange.between(
                                                List.of("7", "'2026-10-01 08:26:54'"),
                                                false,
                                                List.of("12")),
                                        null)));
        out.append("-- key slice of the NULL keys of a huge block\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.keySlice(
                                        "202611",
                                        "202611_42_42_0",
                                        42,
                                        List.of("tenant"),
                                        KeyRange.all(),
                                        "isNull(tenant)")));
        UnitQuery shaped =
                UnitQuery.of(
                        "d",
                        "t",
                        ReadShape.of(
                                List.of(
                                        new Column("my-col", "UInt32", "", "", true),
                                        new Column("we`ird", "String", "", "", false),
                                        new Column("s", "Nullable(String)", "", "", false),
                                        new Column("fs", "Array(FixedString(2))", "", "", false),
                                        new Column("m", "Map(String, UInt8)", "", "", false),
                                        new Column(
                                                "lc",
                                                "Map(LowCardinality(String), Nullable(Int64))",
                                                "",
                                                "",
                                                false))),
                        List.of("`my-col`", "NOT archived"));
        out.append("-- quoted names, text, maps and an operator sort key\n")
                .append(
                        sql(
                                shaped,
                                ReadUnit.tile(
                                        "all",
                                        IntervalSet.parse("1-3,5"),
                                        List.of("`my-col`", "NOT archived"),
                                        KeyRange.between(List.of("1", "0"), true, List.of("2")),
                                        null)));
        out.append("-- open range\n")
                .append(
                        sql(
                                orders,
                                ReadUnit.tile(
                                        "202610",
                                        IntervalSet.parse("4-9"),
                                        List.of("tenant"),
                                        KeyRange.all(),
                                        null)));
        Golden.assertMatches("unit-query-sql.txt", out.toString());
    }
}
