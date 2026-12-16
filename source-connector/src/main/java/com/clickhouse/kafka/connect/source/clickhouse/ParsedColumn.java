package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseUtils;
import com.clickhouse.kafka.connect.source.model.Column;

/** A selected column with its ClickHouse type parsed once, and what the reader derives from it. */
final class ParsedColumn {

    private final Column column;
    private final ClickHouseColumn type;
    private final String quotedName;
    private final String resultType;
    private final String comparableForm;

    ParsedColumn(Column column) {
        this.column = column;
        this.type = ClickHouseColumn.of(column.name(), column.type());
        this.quotedName = quote(column.name());
        this.resultType = isMap() ? entriesType(type) : column.type();
        this.comparableForm = comparableForm(ClickHouseColumn.of(column.name(), resultType));
    }

    Column column() {
        return column;
    }

    String name() {
        return column.name();
    }

    String type() {
        return column.type();
    }

    String quotedName() {
        return quotedName;
    }

    boolean isMap() {
        return type.getDataType() == ClickHouseDataType.Map;
    }

    /** Whether the column holds text anywhere in its type, e.g. inside an Array or a Map. */
    boolean holdsText() {
        return holdsText(type);
    }

    /** The type the read returns: a Map comes back as {@code Array(Tuple(K, V))}. */
    String resultType() {
        return resultType;
    }

    /** What decides the values sent; LowCardinality doesn't (and mapKeys drops it). */
    String comparableForm() {
        return comparableForm;
    }

    static String comparableForm(ClickHouseColumn type) {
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

    private static String entriesType(ClickHouseColumn map) {
        return "Array(Tuple("
                + map.getKeyInfo().getOriginalTypeName()
                + ", "
                + map.getValueInfo().getOriginalTypeName()
                + "))";
    }

    private static boolean holdsText(ClickHouseColumn type) {
        ClickHouseDataType dataType = type.getDataType();
        if (dataType == ClickHouseDataType.String || dataType == ClickHouseDataType.FixedString) {
            return true;
        }
        return type.getNestedColumns().stream().anyMatch(ParsedColumn::holdsText);
    }

    private static String quote(String identifier) {
        return "`" + ClickHouseUtils.escape(identifier, '`') + "`";
    }
}
