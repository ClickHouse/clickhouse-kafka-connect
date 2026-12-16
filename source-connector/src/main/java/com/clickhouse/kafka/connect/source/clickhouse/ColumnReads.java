package com.clickhouse.kafka.connect.source.clickhouse;

import java.util.List;

/**
 * How a column is read, beyond selecting it: rules that rewrite its expression in the unit read.
 * Data rows apply every rule in order; marker rows only those that change the result's type, so the
 * two branches of the {@code UNION ALL} agree.
 */
final class ColumnReads {

    interface ColumnRead {
        String id();

        boolean appliesTo(ParsedColumn column);

        /** Whether marker rows need it too: true when it changes the column's result type. */
        boolean changesType();

        String read(ParsedColumn column, String expression);
    }

    static final List<ColumnRead> ALL = List.of(new MapAsEntries(), new TextValidUtf8());

    private ColumnReads() {}

    static String dataRow(ParsedColumn column) {
        String expression = column.quotedName();
        for (ColumnRead rule : ALL) {
            if (rule.appliesTo(column)) {
                expression = rule.read(column, expression);
            }
        }
        return aliased(column, expression);
    }

    static String markerRow(ParsedColumn column, String expression) {
        for (ColumnRead rule : ALL) {
            if (rule.changesType() && rule.appliesTo(column)) {
                expression = rule.read(column, expression);
            }
        }
        return aliased(column, expression);
    }

    private static String aliased(ParsedColumn column, String expression) {
        return expression.equals(column.quotedName())
                ? expression
                : ReadSql.as(expression, column.quotedName());
    }

    // client-v2 decodes a Map into a LinkedHashMap, so duplicate keys collapse into one
    static final class MapAsEntries implements ColumnRead {
        @Override
        public String id() {
            return "read.map-as-entries";
        }

        @Override
        public boolean appliesTo(ParsedColumn column) {
            return column.isMap();
        }

        @Override
        public boolean changesType() {
            return true;
        }

        @Override
        public String read(ParsedColumn column, String expression) {
            return ReadSql.mapEntries(expression);
        }
    }

    // client-v2 decodes text as UTF-8 and silently replaces bytes that aren't, so a column holding
    // text anywhere in its type stops the read instead. toString renders nested values with their
    // bytes, so one check covers Array, Map and Tuple elements too.
    static final class TextValidUtf8 implements ColumnRead {
        @Override
        public String id() {
            return "read.text-valid-utf8";
        }

        @Override
        public boolean appliesTo(ParsedColumn column) {
            return column.holdsText();
        }

        @Override
        public boolean changesType() {
            return false;
        }

        @Override
        public String read(ParsedColumn column, String expression) {
            String message =
                    literal("column " + column.name() + " holds a value that is not valid UTF-8");
            return ReadSql.validUtf8(column.quotedName(), expression, message);
        }

        private static String literal(String text) {
            return text.replace("\\", "\\\\").replace("'", "\\'");
        }
    }
}
