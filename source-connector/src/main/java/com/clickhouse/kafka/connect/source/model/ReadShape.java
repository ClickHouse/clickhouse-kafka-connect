package com.clickhouse.kafka.connect.source.model;

import java.util.List;
import java.util.stream.Collectors;

/**
 * The columns a unit read returns and a record sends, in order: the stored ones, as {@code SELECT
 * *} returns them (not MATERIALIZED, ALIAS or EPHEMERAL). The reader and the record builder share
 * one instance, so they can't disagree on which value is which column.
 */
public final class ReadShape {

    private final List<Column> columns;
    private final List<String> names;

    private ReadShape(List<Column> columns) {
        this.columns = columns;
        this.names = columns.stream().map(Column::name).collect(Collectors.toUnmodifiableList());
    }

    /** The selected columns of {@code tableColumns}, in table order. */
    public static ReadShape of(List<Column> tableColumns) {
        return new ReadShape(
                tableColumns.stream()
                        .filter(Column::isSelected)
                        .collect(Collectors.toUnmodifiableList()));
    }

    public List<Column> columns() {
        return columns;
    }

    public List<String> names() {
        return names;
    }

    public int size() {
        return columns.size();
    }

    @Override
    public String toString() {
        return names.toString();
    }
}
