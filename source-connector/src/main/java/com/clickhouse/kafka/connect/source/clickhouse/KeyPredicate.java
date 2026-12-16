package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * The filter of a tile after its partition: its closed set as block ranges, its key range, and its
 * edge predicate. Expects a unit that passed {@link PlanInputRules}; the key expressions come from
 * the table, never from the plan.
 */
final class KeyPredicate {

    private final List<String> sortKey;

    KeyPredicate(List<String> sortKey) {
        this.sortKey = List.copyOf(sortKey);
    }

    String sql(ReadUnit unit) {
        StringBuilder sql = new StringBuilder(ReadSql.AND).append(blocks(unit.requiredBlocks()));
        List<String> key = sortKey.subList(0, unit.keyColumns().size());
        String range = range(parenthesized(key), unit.range());
        if (!range.isEmpty()) {
            sql.append(ReadSql.AND).append(range);
        }
        unit.extraPredicate()
                .ifPresent(p -> sql.append(ReadSql.AND).append('(').append(p).append(')'));
        return sql.toString();
    }

    private static String blocks(IntervalSet blocks) {
        List<String> ranges = new ArrayList<>();
        for (long[] range : blocks.ranges()) {
            ranges.add(
                    range[0] == range[1]
                            ? ReadSql.block(range[0])
                            : ReadSql.blocks(range[0], range[1]));
        }
        return ranges.isEmpty() ? ReadSql.NO_BLOCKS : "(" + String.join(" OR ", ranges) + ")";
    }

    // A key expression can contain an operator that binds looser than a comparison (NOT archived):
    // in parentheses, (NOT archived) >= 0 compares the key, not NOT (archived >= 0).
    private static List<String> parenthesized(List<String> key) {
        return key.stream().map(e -> "(" + e + ")").collect(Collectors.toUnmodifiableList());
    }

    // Written column by column: the only form ClickHouse's primary index prunes on.
    private static String range(List<String> columns, KeyRange range) {
        if (range.equalToKey().isPresent()) {
            List<String> values = range.equalToKey().get();
            List<String> terms = new ArrayList<>();
            for (int i = 0; i < values.size(); i++) {
                terms.add(columns.get(i) + " = " + values.get(i));
            }
            return "(" + String.join(" AND ", terms) + ")";
        }
        List<String> bounds = new ArrayList<>();
        range.lower()
                .ifPresent(
                        lo ->
                                bounds.add(
                                        compare(
                                                columns,
                                                lo,
                                                0,
                                                range.lowerExclusive() ? ">" : ">=")));
        range.upper().ifPresent(hi -> bounds.add(compare(columns, hi, 0, "<")));
        return String.join(" AND ", bounds);
    }

    // (a, b) >= (x, y) as a > x OR (a = x AND b >= y), which the primary index can use
    private static String compare(List<String> columns, List<String> values, int i, String op) {
        String column = columns.get(i);
        String value = values.get(i);
        if (i == values.size() - 1) {
            return column + " " + op + " " + value;
        }
        String strict = op.startsWith(">") ? ">" : "<";
        return "("
                + column
                + " "
                + strict
                + " "
                + value
                + " OR ("
                + column
                + " = "
                + value
                + " AND "
                + compare(columns, values, i + 1, op)
                + "))";
    }
}
