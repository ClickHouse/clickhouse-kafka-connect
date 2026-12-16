package com.clickhouse.kafka.connect.source.clickhouse;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The two select lists of a unit read, built once for the read shape: the data rows of the table,
 * and the marker rows from {@code system.parts}, which have the same columns and types.
 */
final class SelectList {

    // A part younger than this at query start may not be in the read's snapshot.
    private static final int SETTLE_SECONDS = 1;

    private final String data;
    private final String markers;
    private final Map<String, Object> typeParameters;

    SelectList(List<ParsedColumn> columns) {
        StringBuilder data = new StringBuilder(ReadSql.SELECT);
        StringBuilder markers = new StringBuilder(ReadSql.SELECT);
        Map<String, Object> types = new HashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            ParsedColumn column = columns.get(i);
            data.append(ColumnReads.dataRow(column)).append(ReadSql.SEPARATOR);
            markers.append(ColumnReads.markerRow(column, ReadSql.defaultOfType(i)))
                    .append(ReadSql.SEPARATOR);
            types.put(ReadSql.typeParameter(i), column.type());
        }
        this.data =
                data.append(ReadSql.DATA_READER_COLUMNS)
                        .append(ReadSql.FROM_TABLE)
                        .append(ReadSql.IN_PARTITION)
                        .toString();
        this.markers =
                markers.append(ReadSql.MARKER_READER_COLUMNS).append(ReadSql.FROM_PARTS).toString();
        this.typeParameters = Map.copyOf(types);
    }

    /** {@code SELECT …} of the data rows, up to the partition filter. */
    String data() {
        return data;
    }

    /** {@code SELECT …} of the marker rows, filtered to {@code partFilter} and parts present. */
    String markers(String partFilter) {
        return markers + partFilter + ReadSql.presentAtQueryStart(SETTLE_SECONDS);
    }

    /** The column types the marker rows' defaults take as parameters. */
    Map<String, Object> typeParameters() {
        return typeParameters;
    }
}
