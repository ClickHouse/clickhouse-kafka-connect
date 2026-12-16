package com.clickhouse.kafka.connect.source.clickhouse;

import java.util.List;

/**
 * The shapers of a unit read, in the order they apply. Data rows apply every shaper; marker rows
 * only those that change the result's type, so the two branches of the {@code UNION ALL} agree.
 */
final class QueryShapers {

    static final List<QueryShaper> ALL =
            List.of(new MapAsEntriesShaper(), new TextValidUtf8Shaper());

    private QueryShapers() {}

    static String dataRow(ParsedColumn column) {
        String expression = column.quotedName();
        for (QueryShaper shaper : ALL) {
            if (shaper.appliesTo(column)) {
                expression = shaper.shape(column, expression);
            }
        }
        return aliased(column, expression);
    }

    static String markerRow(ParsedColumn column, String expression) {
        for (QueryShaper shaper : ALL) {
            if (shaper.changesType() && shaper.appliesTo(column)) {
                expression = shaper.shape(column, expression);
            }
        }
        return aliased(column, expression);
    }

    private static String aliased(ParsedColumn column, String expression) {
        return expression.equals(column.quotedName())
                ? expression
                : ReadSql.as(expression, column.quotedName());
    }
}
