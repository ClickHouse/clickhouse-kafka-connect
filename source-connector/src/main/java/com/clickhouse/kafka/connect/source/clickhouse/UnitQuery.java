package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.ResultHeader.ResultColumn;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The SQL that reads one unit. A tile also returns one marker row per part the answering server had
 * when the query started (a hinted tile: per named part still active), so the same request proves
 * which blocks it covered. The select lists are built once; a unit adds only its filters.
 */
final class UnitQuery {

    private final String database;
    private final String table;
    private final List<ParsedColumn> columns;
    private final List<ResultColumn> expectedHeader;
    private final SelectList select;
    private final KeyPredicate keyPredicate;

    private UnitQuery(String database, String table, ReadShape shape, List<String> sortKey) {
        this.database = database;
        this.table = table;
        this.columns =
                shape.columns().stream()
                        .map(ParsedColumn::new)
                        .collect(Collectors.toUnmodifiableList());
        this.expectedHeader =
                columns.stream()
                        .map(c -> new ResultColumn(c.name(), c.type(), c.comparableForm()))
                        .collect(Collectors.toUnmodifiableList());
        this.select = new SelectList(columns);
        this.keyPredicate = new KeyPredicate(sortKey);
    }

    /** Reads the columns of {@code shape}, in its order. */
    static UnitQuery of(String database, String table, ReadShape shape, List<String> sortKey) {
        return new UnitQuery(database, table, shape, sortKey);
    }

    List<String> columnNames() {
        return columns.stream().map(ParsedColumn::name).collect(Collectors.toUnmodifiableList());
    }

    /** The unit's plan values must have passed the query-input rules ({@code ReadGuard.unit}). */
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
                        .append(
                                select.markers(
                                        ReadSql.MARKER_OF_PART, ReadSql.ACTIVE_AFTER_THE_SNAPSHOT));
                break;
            case HOLDING_PART:
                params.put(ReadSql.PART_NAME, unit.part().orElseThrow());
                // ClickHouse moves the block filter to PREWHERE itself
                sql.append(ReadSql.IN_PART)
                        .append(ReadSql.AND)
                        .append(KeyPredicate.blocks(unit.requiredBlocks()))
                        .append(ReadSql.UNION_ALL)
                        .append(
                                select.markers(
                                        ReadSql.MARKER_OF_PART, ReadSql.ACTIVE_AFTER_THE_SNAPSHOT));
                break;
            case KEY_SLICE:
                params.put(ReadSql.PART_NAME, unit.part().orElseThrow());
                // the block and the key range select the same rows in a fresh or a merged part
                sql.append(ReadSql.IN_PART)
                        .append(keyPredicate.sql(unit))
                        .append(ReadSql.UNION_ALL)
                        .append(
                                select.markers(
                                        ReadSql.MARKER_OF_PART, ReadSql.ACTIVE_AFTER_THE_SNAPSHOT));
                break;
            case TILE:
                sql.append(keyPredicate.sql(unit))
                        .append(ReadSql.UNION_ALL)
                        .append(select.markers("", ReadSql.PRESENT_AT_QUERY_START));
                break;
            case HINTED_TILE:
                params.put(ReadSql.PART_NAMES, unit.hintedParts());
                // the parts are named, so they count only while active, as a part read by name
                sql.append(keyPredicate.sql(unit))
                        .append(ReadSql.IN_PARTS)
                        .append(ReadSql.UNION_ALL)
                        .append(
                                select.markers(
                                        ReadSql.MARKERS_OF_PARTS,
                                        ReadSql.ACTIVE_AFTER_THE_SNAPSHOT));
                break;
            default:
                throw new IllegalStateException("no query for unit kind " + unit.kind());
        }
        return new Statement(sql.toString(), params);
    }

    /** The result's columns next to the ones this task started with. */
    ResultHeader header(List<ClickHouseColumn> resultColumns) {
        List<ResultColumn> returned =
                resultColumns.stream()
                        .map(
                                c ->
                                        new ResultColumn(
                                                c.getColumnName(),
                                                c.getOriginalTypeName(),
                                                ParsedColumn.comparableForm(c)))
                        .collect(Collectors.toUnmodifiableList());
        return new ResultHeader(expectedHeader, returned);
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
