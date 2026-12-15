package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The SQL that reads one unit. A tile also returns one marker row per part the answering server had
 * when the query started, so the same request proves which blocks it covered.
 */
final class UnitQuery {

    /**
     * More ranges make the query too large to parse and slow to filter; the planner stays below.
     */
    static final int MAX_CLOSED_SET_RANGES = 1_000;

    // A part younger than this at query start may not be in the read's snapshot.
    private static final int SETTLE_SECONDS = 1;

    // Key values and edge predicates come from the plan stored in the offsets, which anyone who
    // can write the offsets topic can change, so only plain literals and fixed forms are used.
    private static final Pattern LITERAL =
            Pattern.compile("-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?|'([^'\\\\]|\\\\.)*'");
    private static final Pattern EDGE = Pattern.compile("(isNull|isNaN)\\((.+)\\)");

    private final String database;
    private final String table;
    private final List<Column> columns;

    private UnitQuery(String database, String table, List<Column> columns) {
        this.database = database;
        this.table = table;
        this.columns = columns;
    }

    /**
     * Selects the columns {@code SELECT *} would: stored ones, not MATERIALIZED, ALIAS, EPHEMERAL.
     */
    static UnitQuery of(String database, String table, List<Column> tableColumns) {
        List<Column> stored =
                tableColumns.stream()
                        .filter(c -> c.defaultKind().isEmpty() || c.defaultKind().equals("DEFAULT"))
                        .collect(Collectors.toUnmodifiableList());
        return new UnitQuery(database, table, stored);
    }

    List<String> columnNames() {
        return columns.stream().map(Column::name).collect(Collectors.toUnmodifiableList());
    }

    Statement statement(ReadUnit unit) {
        Map<String, Object> params = new HashMap<>();
        params.put("db", database);
        params.put("table", table);
        params.put("p", unit.partition());
        StringBuilder sql = new StringBuilder("SELECT ");
        for (Column column : columns) {
            sql.append(quote(column.name())).append(", ");
        }
        sql.append("toString(_partition_id) AS __p, toUInt64(_block_number) AS __b,")
                .append(" toUInt64(_block_offset) AS __o, toString(_part) AS __part,")
                .append(" toUInt8(1) AS __s FROM {db:Identifier}.{table:Identifier}")
                .append(" WHERE _partition_id = {p:String}");
        if (unit.kind() == ReadUnit.Kind.FRESH_PART) {
            params.put("part", unit.part().orElseThrow());
            sql.append(" AND _part = {part:String}");
            // the marker proves the part is there even if every row was deleted
            sql.append(" UNION ALL ")
                    .append(markerRows(params, " AND __parts.name = {part:String}"));
            return new Statement(sql.toString(), params);
        }
        sql.append(" AND ").append(blockPredicate(unit.requiredBlocks()));
        String key = keyPredicate(unit.keyColumns(), unit.range());
        if (!key.isEmpty()) {
            sql.append(" AND ").append(key);
        }
        unit.extraPredicate()
                .ifPresent(
                        p -> sql.append(" AND (").append(edge(p, unit.keyColumns())).append(')'));
        sql.append(" UNION ALL ").append(markerRows(params, ""));
        return new Statement(sql.toString(), params);
    }

    private String markerRows(Map<String, Object> params, String partFilter) {
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < columns.size(); i++) {
            params.put("t" + i, columns.get(i).type());
            sql.append("defaultValueOfTypeName({t")
                    .append(i)
                    .append(":String}) AS ")
                    .append(quote(columns.get(i).name()))
                    .append(", ");
        }
        // qualified, so a table column called name, active, … can't shadow the part's own
        return sql.append("__parts.partition_id, toUInt64(0), toUInt64(0), __parts.name,")
                .append(" toUInt8(0) FROM system.parts AS __parts")
                .append(" WHERE __parts.database = {db:String} AND __parts.table = {table:String}")
                .append(" AND __parts.partition_id = {p:String}")
                .append(partFilter)
                .append(" AND __parts.modification_time < now() - ")
                .append(SETTLE_SECONDS)
                .append(" AND (__parts.active OR __parts.remove_time >= now() - ")
                .append(SETTLE_SECONDS)
                .append(')')
                .toString();
    }

    private static String blockPredicate(IntervalSet blocks) {
        if (blocks.rangeCount() > MAX_CLOSED_SET_RANGES) {
            throw new IllegalArgumentException(
                    "closed set of "
                            + blocks.rangeCount()
                            + " ranges; at most "
                            + MAX_CLOSED_SET_RANGES);
        }
        List<String> ranges = new ArrayList<>();
        for (long[] range : blocks.ranges()) {
            ranges.add(
                    range[0] == range[1]
                            ? "_block_number = " + range[0]
                            : "_block_number BETWEEN " + range[0] + " AND " + range[1]);
        }
        return ranges.isEmpty() ? "0" : "(" + String.join(" OR ", ranges) + ")";
    }

    private static String edge(String predicate, List<String> keyColumns) {
        Matcher m = EDGE.matcher(predicate);
        if (!m.matches() || !keyColumns.contains(m.group(2))) {
            throw new IdentityConflictException(
                    "plan carries an unexpected edge predicate: " + predicate);
        }
        return predicate;
    }

    private static List<String> literals(List<String> values, List<String> columns) {
        if (values.size() > columns.size()) {
            throw new IdentityConflictException(
                    "plan carries "
                            + values.size()
                            + " key values for "
                            + columns.size()
                            + " key columns");
        }
        for (String value : values) {
            if (!LITERAL.matcher(value).matches()) {
                throw new IdentityConflictException(
                        "plan carries a key value that isn't a plain literal: " + value);
            }
        }
        return values;
    }

    // Written column by column: the only form ClickHouse's primary index prunes on.
    private static String keyPredicate(List<String> columns, KeyRange range) {
        if (range.equalToKey().isPresent()) {
            List<String> values = literals(range.equalToKey().get(), columns);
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
                                                literals(lo, columns),
                                                0,
                                                range.lowerExclusive() ? ">" : ">=")));
        range.upper().ifPresent(hi -> bounds.add(compare(columns, literals(hi, columns), 0, "<")));
        return String.join(" AND ", bounds);
    }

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

    private static String quote(String identifier) {
        return "`" + identifier.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }

    /** A query and its server-side parameters. */
    static final class Statement {
        private final String sql;
        private final Map<String, Object> params;

        Statement(String sql, Map<String, Object> params) {
            this.sql = sql;
            this.params = Collections.unmodifiableMap(params);
        }

        String sql() {
            return sql;
        }

        Map<String, Object> params() {
            return params;
        }
    }
}
