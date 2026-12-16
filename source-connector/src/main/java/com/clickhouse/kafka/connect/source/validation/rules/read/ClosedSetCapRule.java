package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

final class ClosedSetCapRule extends AbstractRule<QueryInput> {

    ClosedSetCapRule() {
        super(
                "plan.closed-set-cap",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "the closed set has at most 1,000 block ranges");
    }

    @Override
    public Optional<Violation> check(QueryInput input) {
        int ranges = input.unit().requiredBlocks().rangeCount();
        return ranges > ReadUnit.MAX_CLOSED_SET_RANGES
                ? violation(
                        "closed set of "
                                + ranges
                                + " ranges; at most "
                                + ReadUnit.MAX_CLOSED_SET_RANGES)
                : Optional.empty();
    }
}
