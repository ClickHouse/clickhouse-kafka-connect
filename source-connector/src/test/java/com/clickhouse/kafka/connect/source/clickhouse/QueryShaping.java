package com.clickhouse.kafka.connect.source.clickhouse;

import java.util.List;
import java.util.stream.Collectors;

/** The package's read shaping, for the rules page. */
public final class QueryShaping {

    private QueryShaping() {}

    /** Each shaper as {@code {id, what it does}}, in the order they apply. */
    public static List<List<String>> shapers() {
        return QueryShapers.ALL.stream()
                .map(shaper -> List.of(shaper.id(), shaper.describe()))
                .collect(Collectors.toList());
    }

    /** The settings every read carries. */
    public static String completeResults() {
        return ClickHouseConnection.COMPLETE_RESULTS.trim();
    }
}
