package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

final class MappableTypeRule extends AbstractRule<ColumnOfTable> {

    MappableTypeRule() {
        super(
                "column.mappable-type",
                Checkpoint.ON_START,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                "a sent column's type can be sent exactly");
    }

    @Override
    public Optional<Violation> check(ColumnOfTable c) {
        Column column = c.column();
        if (!column.isSelected()) {
            return Optional.empty();
        }
        return BuiltInConverters.refusalOf(column.type())
                .flatMap(
                        reason ->
                                violation(
                                        "column "
                                                + column.name()
                                                + " has type "
                                                + column.type()
                                                + ", which the connector can't send ("
                                                + reason
                                                + "); change the column's type or leave the table"
                                                + " out"));
    }
}
