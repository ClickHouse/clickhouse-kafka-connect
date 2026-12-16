package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The SQL that reads one unit. A tile also returns one marker row per part the answering server had
 * when the query started, so the same request proves which blocks it covered. The select lists are
 * built once; a unit adds only its filters.
 */
final class UnitQuery {

    private final String database;
    private final String table;
    private final List<ParsedColumn> columns;
    // The sort key as the server prints it. The plan's copy comes from the offsets topic, so it is
    // only compared with this one, never written into the SQL.
    private final List<String> sortKey;
    private final SelectList select;
    private final KeyPredicate keyPredicate;
    private final ResultTypes resultTypes;

    private UnitQuery(String database, String table, ReadShape shape, List<String> sortKey) {
        this.database = database;
        this.table = table;
        this.columns =
                shape.columns().stream()
                        .map(ParsedColumn::new)
                        .collect(Collectors.toUnmodifiableList());
        this.sortKey = List.copyOf(sortKey);
        this.select = new SelectList(columns);
        this.keyPredicate = new KeyPredicate(sortKey);
        this.resultTypes = new ResultTypes(columns);
    }

    /** Reads the columns of {@code shape}, in its order. */
    static UnitQuery of(String database, String table, ReadShape shape, List<String> sortKey) {
        return new UnitQuery(database, table, shape, sortKey);
    }

    List<String> columnNames() {
        return columns.stream().map(ParsedColumn::name).collect(Collectors.toUnmodifiableList());
    }

    /**
     * @throws com.clickhouse.kafka.connect.source.error.IdentityConflictException if the unit's
     *     plan input breaks a {@link PlanInputRules} rule
     */
    Statement statement(ReadUnit unit) {
        Map<String, Object> params = new HashMap<>(select.typeParameters());
        params.put(ReadSql.DATABASE, database);
        params.put(ReadSql.TABLE, table);
        params.put(ReadSql.PARTITION_ID, unit.partition());
        StringBuilder sql = new StringBuilder(select.data());
        switch (unit.kind()) {
            case FRESH_PART:
                params.put(ReadSql.PART_NAME, unit.part().orElseThrow());
                // the marker proves the part is there even if every row was deleted
                sql.append(ReadSql.IN_PART)
                        .append(ReadSql.UNION_ALL)
                        .append(select.markers(ReadSql.MARKER_OF_PART));
                break;
            case TILE:
                PlanInputRules.require(unit, sortKey);
                sql.append(keyPredicate.sql(unit))
                        .append(ReadSql.UNION_ALL)
                        .append(select.markers(""));
                break;
            default:
                throw new IllegalStateException("no query for unit kind " + unit.kind());
        }
        return new Statement(sql.toString(), params);
    }

    /**
     * @throws IneligibleTableException if the result's columns aren't the ones this task started
     *     with ({@link ResultTypes})
     */
    void requireTypesAsAtTaskStart(List<ClickHouseColumn> resultColumns) {
        resultTypes.require(resultColumns);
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
