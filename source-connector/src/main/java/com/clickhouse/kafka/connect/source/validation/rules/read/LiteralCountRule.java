package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

final class LiteralCountRule extends AbstractRule<QueryInput> {

    LiteralCountRule() {
        super(
                "plan.literal-count",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "no more key values than key columns");
    }

    @Override
    public Optional<Violation> check(QueryInput input) {
        int columns = input.unit().keyColumns().size();
        return input.keyValues().stream()
                .filter(values -> values.size() > columns)
                .findFirst()
                .flatMap(
                        values ->
                                violation(
                                        "plan carries "
                                                + values.size()
                                                + " key values for "
                                                + columns
                                                + " key columns"));
    }
}
