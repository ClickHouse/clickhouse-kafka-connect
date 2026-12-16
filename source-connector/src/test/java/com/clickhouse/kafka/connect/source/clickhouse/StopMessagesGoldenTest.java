package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.Golden;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.validation.CheckedReads;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Every stop's type and message, exactly: moving the checks into rules must not change them. */
class StopMessagesGoldenTest {

    private static final CheckedQuery QUERY =
            CheckedQuery.of(
                    "shop",
                    "orders",
                    ReadShape.of(
                            List.of(
                                    new Column("tenant", "UInt32", "", "", true),
                                    new Column("ts", "DateTime64(3)", "", "", true))),
                    List.of("tenant", "ts"));

    private static final ReadUnit TILE =
            ReadUnit.tile(
                    "202610", IntervalSet.parse("1-10,12"), List.of("id"), KeyRange.all(), null);

    private static ReadUnit tile(List<String> key, KeyRange range, String edge) {
        return ReadUnit.tile("202610", IntervalSet.of(1), key, range, edge);
    }

    private static ReadRow row(String partition, long block, long offset, String part) {
        return new ReadRow(RowId.of(partition, block, offset), part, List.of());
    }

    private static String stop(String name, Runnable action) {
        try {
            action.run();
            return "-- " + name + "\n(no stop)\n";
        } catch (RuntimeException e) {
            return "-- "
                    + name
                    + "\n"
                    + e.getClass().getSimpleName()
                    + ": "
                    + e.getMessage()
                    + "\n";
        }
    }

    @Test
    void stopMessagesAreUnchanged() {
        long[] many = new long[ReadUnit.MAX_CLOSED_SET_RANGES + 1];
        for (int i = 0; i < many.length; i++) {
            many[i] = 2L * i;
        }
        StringBuilder out = new StringBuilder();
        out.append(
                stop(
                        "plan key isn't the sort key",
                        () -> QUERY.statement(tile(List.of("ts"), KeyRange.all(), null))));
        out.append(
                stop(
                        "literal isn't plain",
                        () ->
                                QUERY.statement(
                                        tile(
                                                List.of("tenant"),
                                                KeyRange.equalTo(List.of("now()")),
                                                null))));
        out.append(
                stop(
                        "too many literals",
                        () ->
                                QUERY.statement(
                                        tile(
                                                List.of("tenant"),
                                                KeyRange.between(
                                                        List.of("1", "2"), false, List.of()),
                                                null))));
        out.append(
                stop(
                        "forged edge predicate",
                        () ->
                                QUERY.statement(
                                        tile(List.of("tenant"), KeyRange.all(), "isNull(other)"))));
        out.append(
                stop(
                        "closed set over the cap",
                        () ->
                                QUERY.statement(
                                        ReadUnit.tile(
                                                "all",
                                                IntervalSet.of(many),
                                                List.of("tenant"),
                                                KeyRange.all(),
                                                null))));
        out.append(
                stop(
                        "result columns out of order",
                        () ->
                                QUERY.requireTypesAsAtTaskStart(
                                        List.of(
                                                ClickHouseColumn.of("ts", "DateTime64(3)"),
                                                ClickHouseColumn.of("tenant", "UInt32")))));
        out.append(
                stop(
                        "result column missing",
                        () ->
                                QUERY.requireTypesAsAtTaskStart(
                                        List.of(ClickHouseColumn.of("tenant", "UInt32")))));
        out.append(
                stop(
                        "type changed since start",
                        () ->
                                QUERY.requireTypesAsAtTaskStart(
                                        List.of(
                                                ClickHouseColumn.of("tenant", "UInt32"),
                                                ClickHouseColumn.of("ts", "DateTime64(6)")))));
        out.append(
                stop(
                        "row of another partition",
                        () ->
                                CheckedReads.check(
                                        TILE,
                                        List.of(row("202611", 3, 0, "202611_1_10_1")),
                                        Set.of())));
        out.append(
                stop(
                        "row outside its part",
                        () ->
                                CheckedReads.check(
                                        TILE,
                                        List.of(row("202610", 11, 0, "202610_1_10_1")),
                                        Set.of())));
        out.append(
                stop(
                        "block not required",
                        () ->
                                CheckedReads.check(
                                        TILE,
                                        List.of(row("202610", 11, 0, "202610_11_11_0")),
                                        Set.of())));
        out.append(
                stop(
                        "duplicate row",
                        () ->
                                CheckedReads.check(
                                        TILE,
                                        List.of(
                                                row("202610", 3, 0, "202610_1_10_1"),
                                                row("202610", 3, 0, "202610_1_10_1")),
                                        Set.of())));
        out.append(
                stop(
                        "malformed part name",
                        () -> CheckedReads.check(TILE, List.of(), Set.of("not-a-part"))));
        Golden.assertMatches("stop-messages.txt", out.toString());
    }
}
