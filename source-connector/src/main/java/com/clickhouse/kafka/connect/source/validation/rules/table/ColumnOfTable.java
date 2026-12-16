package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;

/** A column with the table it belongs to, for the column rules. */
public final class ColumnOfTable {

    private final Column column;
    private final TableSnapshot table;

    public ColumnOfTable(Column column, TableSnapshot table) {
        this.column = column;
        this.table = table;
    }

    Column column() {
        return column;
    }

    TableSnapshot table() {
        return table;
    }
}
