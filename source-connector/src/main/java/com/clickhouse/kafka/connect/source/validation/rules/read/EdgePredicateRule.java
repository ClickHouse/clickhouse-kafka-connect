package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// isNull or isNaN of one of the key's own expressions, nothing else
final class EdgePredicateRule extends AbstractRule<QueryInput> {

    private static final Pattern EDGE = Pattern.compile("(isNull|isNaN)\\((.+)\\)");

    EdgePredicateRule() {
        super(
                "plan.edge-predicate",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "an edge predicate is isNull or isNaN of a key column");
    }

    @Override
    public Optional<Violation> check(QueryInput input) {
        return input.unit()
                .extraPredicate()
                .filter(
                        predicate -> {
                            Matcher m = EDGE.matcher(predicate);
                            return !m.matches() || !input.unit().keyColumns().contains(m.group(2));
                        })
                .flatMap(
                        predicate ->
                                violation(
                                        "plan carries an unexpected edge predicate: " + predicate));
    }
}
