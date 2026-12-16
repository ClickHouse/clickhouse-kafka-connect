package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;

/** A column with the table it belongs to and how it's sent, for the column rules. */
public final class ColumnOfTable {

    private final Column column;
    private final TableSnapshot table;
    private final RecordFormat format;

    public ColumnOfTable(Column column, TableSnapshot table, RecordFormat format) {
        this.column = column;
        this.table = table;
        this.format = format;
    }

    Column column() {
        return column;
    }

    TableSnapshot table() {
        return table;
    }

    RecordFormat format() {
        return format;
    }
}
