package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadShape;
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
    // The sort key as the server prints it. The plan's copy comes from the offsets topic, so it is
    // only compared with this one, never written into the SQL.
    private final List<String> sortKey;

    private UnitQuery(String database, String table, List<Column> columns, List<String> sortKey) {
        this.database = database;
        this.table = table;
        this.columns = columns;
        this.sortKey = List.copyOf(sortKey);
    }

    /** Reads the columns of {@code shape}, in its order. */
    static UnitQuery of(String database, String table, ReadShape shape, List<String> sortKey) {
        return new UnitQuery(database, table, shape.columns(), sortKey);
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
            sql.append(checked(column)).append(", ");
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
        List<String> key = trustedKey(unit);
        String range = keyPredicate(parenthesized(key), unit.range());
        if (!range.isEmpty()) {
            sql.append(" AND ").append(range);
        }
        unit.extraPredicate().ifPresent(p -> sql.append(" AND (").append(edge(p, key)).append(')'));
        sql.append(" UNION ALL ").append(markerRows(params, ""));
        return new Statement(sql.toString(), params);
    }

    /**
     * Checks the result's leading columns, by position, against the columns this task was built
     * with: their names, in order, and their types. The types come from {@code system.columns} when
     * this task started; a restarted task reads them again and checks the table again. So this
     * catches a type changed while the task runs (e.g. to a finer DateTime64), which the mapping
     * built at start would convert wrongly. A change across a restart appears as a new schema.
     *
     * @throws IneligibleTableException naming the column and both types
     */
    void requireTypesAsAtTaskStart(List<ClickHouseColumn> resultColumns) {
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            if (i >= resultColumns.size()) {
                throw new IneligibleTableException(
                        "result has no column " + (i + 1) + " for " + column.name());
            }
            ClickHouseColumn resultColumn = resultColumns.get(i);
            if (!resultColumn.getColumnName().equals(column.name())) {
                throw new IneligibleTableException(
                        "result column "
                                + (i + 1)
                                + " is "
                                + resultColumn.getColumnName()
                                + ", not "
                                + column.name()
                                + "; restart the connector to check the table again");
            }
            ClickHouseColumn expectedType = ClickHouseColumn.of(column.name(), readType(column));
            if (!comparableForm(expectedType).equals(comparableForm(resultColumn))) {
                throw new IneligibleTableException(
                        "column "
                                + column.name()
                                + " is now "
                                + resultColumn.getOriginalTypeName()
                                + ", not "
                                + column.type()
                                + " as when the task started; restart it to check the table"
                                + " again");
            }
        }
    }

    // the type the query returns: a Map comes back as Array(Tuple(K, V))
    private static String readType(Column column) {
        ClickHouseColumn type = ClickHouseColumn.of(column.name(), column.type());
        if (type.getDataType() != ClickHouseDataType.Map) {
            return column.type();
        }
        return "Array(Tuple("
                + type.getKeyInfo().getOriginalTypeName()
                + ", "
                + type.getValueInfo().getOriginalTypeName()
                + "))";
    }

    // what decides the values sent; LowCardinality doesn't (and mapKeys drops it)
    private static String comparableForm(ClickHouseColumn type) {
        StringBuilder out =
                new StringBuilder(type.getDataType().name())
                        .append(type.isNullable() ? "?" : "")
                        .append('/')
                        .append(type.getPrecision())
                        .append('/')
                        .append(type.getScale())
                        .append('/')
                        .append(type.hasTimeZone() ? type.getTimeZone().getID() : "")
                        .append('/')
                        .append(String.join(",", type.getEnumConstants().getNames()))
                        .append('[');
        for (ClickHouseColumn nested : type.getNestedColumns()) {
            out.append(nested.getColumnName())
                    .append(':')
                    .append(comparableForm(nested))
                    .append(';');
        }
        return out.append(']').toString();
    }

    // A Map is read as its entries: client-v2 would collapse duplicate keys into one.
    private static String selected(Column column, String value) {
        String read = isMap(column) ? entries(value) : value;
        return read.equals(quote(column.name())) ? read : read + " AS " + quote(column.name());
    }

    private static boolean isMap(Column column) {
        return ClickHouseColumn.of(column.name(), column.type()).getDataType()
                == ClickHouseDataType.Map;
    }

    private static String entries(String value) {
        return "arrayZip(mapKeys(" + value + "), mapValues(" + value + "))";
    }

    // client-v2 decodes text as UTF-8 and silently replaces bytes that aren't, so a column holding
    // text anywhere in its type stops the read instead. toString renders nested values with their
    // bytes, so one check covers Array, Map and Tuple elements too.
    private static String checked(Column column) {
        String name = quote(column.name());
        if (!holdsText(ClickHouseColumn.of(column.name(), column.type()))) {
            return selected(column, name);
        }
        String read = isMap(column) ? entries(name) : name;
        // the CAST drops LowCardinality, which throwIf misreads as true
        return "if(throwIf(CAST(NOT ifNull(isValidUTF8(toString("
                + name
                + ")), 1) AS UInt8), '"
                + literal("column " + column.name() + " holds a value that is not valid UTF-8")
                + "') = 0, "
                + read
                + ", "
                + read
                + ") AS "
                + name;
    }

    private static boolean holdsText(ClickHouseColumn type) {
        ClickHouseDataType dataType = type.getDataType();
        if (dataType == ClickHouseDataType.String || dataType == ClickHouseDataType.FixedString) {
            return true;
        }
        return type.getNestedColumns().stream().anyMatch(UnitQuery::holdsText);
    }

    private static String literal(String text) {
        return text.replace("\\", "\\\\").replace("'", "\\'");
    }

    private String markerRows(Map<String, Object> params, String partFilter) {
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < columns.size(); i++) {
            params.put("t" + i, columns.get(i).type());
            sql.append(selected(columns.get(i), "defaultValueOfTypeName({t" + i + ":String})"))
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

    // A key expression can contain an operator that binds looser than a comparison (NOT archived):
    // in parentheses, (NOT archived) >= 0 compares the key, not NOT (archived >= 0).
    private static List<String> parenthesized(List<String> key) {
        return key.stream().map(e -> "(" + e + ")").collect(Collectors.toUnmodifiableList());
    }

    // A prefix is accepted: MODIFY ORDER BY can only append, so an older plan's key is a prefix.
    private List<String> trustedKey(ReadUnit unit) {
        List<String> planned = unit.keyColumns();
        if (planned.size() > sortKey.size()
                || !sortKey.subList(0, planned.size()).equals(planned)) {
            throw new IdentityConflictException(
                    "plan's key " + planned + " isn't the table's sort key " + sortKey);
        }
        return sortKey.subList(0, planned.size());
    }

    private static String blockPredicate(IntervalSet blocks) {
        if (blocks.rangeCount() > MAX_CLOSED_SET_RANGES) {
            throw new IdentityConflictException(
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
