package com.clickhouse.kafka.connect.source.convert;

import java.util.Optional;

/**
 * Turns one column's ClickHouse values into Connect values. Chosen once per column at start, so its
 * schema is the same for every row. A value is converted exactly or the conversion throws {@code
 * DataException}, which stops the task: a skipped value would lose data.
 */
public interface ColumnConverter {

    /** Stable, e.g. {@code builtin} or {@code acme.fixedstring-bytes}. */
    String id();

    /** Why this converter can't send a column of this ClickHouse type, or empty if it can. */
    Optional<String> refusal(String clickHouseType);

    /** The schema and conversion for a column of a type this converter doesn't refuse. */
    ColumnType forColumn(String column, String clickHouseType);
}
