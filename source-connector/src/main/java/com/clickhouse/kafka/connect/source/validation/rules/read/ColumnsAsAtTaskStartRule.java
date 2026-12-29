package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.ResultHeader.ResultColumn;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Optional;

/**
 * Checks the result's leading columns, by position, against the columns the task was built with:
 * their names, in order, and their types. The types come from {@code system.columns} when the task
 * started; a restarted task reads them again and checks the table again. So this catches a type
 * changed while the task runs (e.g. to a finer DateTime64), which the mapping built at start would
 * convert wrongly. A change across a restart appears as a new schema.
 */
final class ColumnsAsAtTaskStartRule extends AbstractRule<ResultHeader> {

    ColumnsAsAtTaskStartRule() {
        super(
                "result.columns-as-at-task-start",
                Checkpoint.AFTER_READ,
                Severity.STOP,
                ReasonCode.SETTINGS,
                "the result's columns are, by position, the names and types the task started with");
    }

    @Override
    public Optional<Violation> check(ResultHeader header) {
        List<ResultColumn> expected = header.expected();
        List<ResultColumn> returned = header.returned();
        for (int i = 0; i < expected.size(); i++) {
            ResultColumn column = expected.get(i);
            if (i >= returned.size()) {
                return violation("result has no column " + (i + 1) + " for " + column.name());
            }
            ResultColumn result = returned.get(i);
            if (!result.name().equals(column.name())) {
                return violation(
                        "result column "
                                + (i + 1)
                                + " is "
                                + result.name()
                                + ", not "
                                + column.name()
                                + "; restart the connector to check the table again");
            }
            if (!column.comparableForm().equals(result.comparableForm())) {
                return violation(
                        "column "
                                + column.name()
                                + " is now "
                                + result.type()
                                + ", not "
                                + column.type()
                                + " as when the task started; restart it to check the table"
                                + " again");
            }
        }
        return Optional.empty();
    }
}
