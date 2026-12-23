package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.model.port.ReadGuard;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.read.QueryInput;
import java.util.List;
import java.util.Optional;

/**
 * Runs the query-input validator before a read, then the result, part-name and row validators as
 * the result streams in.
 */
final class ValidatedReads implements ReadGuard {

    private final Validator<QueryInput> queryInput;
    // the sort key as the server prints it; the plan's copy is only compared with it
    private final List<String> sortKey;
    private final Validator<ResultHeader> result;
    private final Validator<String> partName;
    private final Validator<RowCheck> row;
    private final Enforcer enforcer;

    ValidatedReads(Validators validators, List<String> sortKey, Enforcer enforcer) {
        this.enforcer = enforcer;
        this.queryInput = stopsOnly(validators.get(ValidatorKey.QUERY_INPUT));
        this.sortKey = List.copyOf(sortKey);
        this.result = stopsOnly(validators.get(ValidatorKey.RESULT));
        this.partName = stopsOnly(validators.get(ValidatorKey.PART_NAME));
        this.row = stopsOnly(validators.get(ValidatorKey.ROW));
    }

    @Override
    public void unit(ReadUnit unit) {
        stopOn(queryInput.firstViolation(new QueryInput(unit, sortKey)));
    }

    @Override
    public void header(ResultHeader header) {
        stopOn(result.firstViolation(header));
    }

    @Override
    public void part(String name) {
        stopOn(partName.firstViolation(name));
    }

    @Override
    public void row(RowCheck check) {
        stopOn(row.firstViolation(check));
    }

    private void stopOn(Optional<Violation> violation) {
        if (violation.isPresent()) {
            enforcer.enforce(violation.get());
        }
    }

    // A read can't be retried from the middle of its stream, and a plan value doesn't change when
    // read again, so these checks can only stop.
    private static <S> Validator<S> stopsOnly(Validator<S> validator) {
        validator.rules().stream()
                .filter(rule -> rule.severity() != Severity.STOP)
                .findFirst()
                .ifPresent(
                        rule -> {
                            throw new IllegalArgumentException(
                                    rule.id() + " checks a read, so it must stop");
                        });
        return validator;
    }
}
