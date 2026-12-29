package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Optional;

// A prefix is accepted: MODIFY ORDER BY can only append, so an older plan's key is a prefix.
final class KeyIsTableKeyRule extends AbstractRule<QueryInput> {

    KeyIsTableKeyRule() {
        super(
                "plan.key-is-table-key",
                Checkpoint.BEFORE_READ,
                Severity.STOP,
                ReasonCode.IDENTITY,
                "the plan's key is a prefix of the table's sort key");
    }

    @Override
    public Optional<Violation> check(QueryInput input) {
        List<String> planned = input.unit().keyColumns();
        List<String> sortKey = input.sortKey();
        boolean prefix =
                planned.size() <= sortKey.size()
                        && sortKey.subList(0, planned.size()).equals(planned);
        return prefix
                ? Optional.empty()
                : violation("plan's key " + planned + " isn't the table's sort key " + sortKey);
    }
}
