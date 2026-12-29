package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

final class LiteralIsPlainRule extends AbstractRule<QueryInput> {

    private static final Pattern LITERAL =
            Pattern.compile(KeyColumnType.PLAIN_NUMBER.pattern() + "|'([^'\\\\]|\\\\.)*'");

    LiteralIsPlainRule() {
        super(
                "plan.literal-is-plain",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "every key value is a plain number or quoted string");
    }

    @Override
    public Optional<Violation> check(QueryInput input) {
        return input.keyValues().stream()
                .flatMap(List::stream)
                .filter(value -> !LITERAL.matcher(value).matches())
                .findFirst()
                .flatMap(
                        value ->
                                violation(
                                        "plan carries a key value that isn't a plain literal: "
                                                + value));
    }
}
