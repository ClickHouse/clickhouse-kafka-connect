package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import java.util.List;

/**
 * The rule {@code result.columns-as-at-task-start}: a read returns the columns the task started
 * with.
 */
final class ResultTypes {

    static final String ID = "result.columns-as-at-task-start";

    private final List<ParsedColumn> columns;

    ResultTypes(List<ParsedColumn> columns) {
        this.columns = columns;
    }

    /**
     * Checks the result's leading columns, by position, against the columns this task was built
     * with: their names, in order, and their types. The types come from {@code system.columns} when
     * this task started; a restarted task reads them again and checks the table again. So this
     * catches a type changed while the task runs (e.g. to a finer DateTime64), which the mapping
     * built at start would convert wrongly. A change across a restart appears as a new schema.
     *
     * @throws IneligibleTableException naming the column and both types
     */
    void require(List<ClickHouseColumn> resultColumns) {
        for (int i = 0; i < columns.size(); i++) {
            ParsedColumn column = columns.get(i);
            if (i >= resultColumns.size()) {
                throw new IneligibleTableException(
                        "result has no column " + (i + 1) + " for " + column.name());
            }
            ClickHouseColumn resultColumn = resultColumns.get(i);
            if (!resultColumn.getColumnName().equals(column.name())) {
                throw new IneligibleTableException(
                        "result column "
                                + (i + 1)
                                + " is "
                                + resultColumn.getColumnName()
                                + ", not "
                                + column.name()
                                + "; restart the connector to check the table again");
            }
            if (!column.comparableForm().equals(ParsedColumn.comparableForm(resultColumn))) {
                throw new IneligibleTableException(
                        "column "
                                + column.name()
                                + " is now "
                                + resultColumn.getOriginalTypeName()
                                + ", not "
                                + column.type()
                                + " as when the task started; restart it to check the table"
                                + " again");
            }
        }
    }
}
