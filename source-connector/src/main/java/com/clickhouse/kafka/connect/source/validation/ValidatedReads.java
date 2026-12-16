package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ReadGuard;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

/** Runs the result, part-name and row validators on a result as it streams in. */
final class ValidatedReads implements ReadGuard {

    private final Validator<ResultHeader> result;
    private final Validator<String> partName;
    private final Validator<RowCheck> row;

    ValidatedReads(Validators validators) {
        this.result = stopsOnly(validators.get(ValidatorKey.RESULT));
        this.partName = stopsOnly(validators.get(ValidatorKey.PART_NAME));
        this.row = stopsOnly(validators.get(ValidatorKey.ROW));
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

    private static void stopOn(Optional<Violation> violation) {
        if (violation.isPresent()) {
            Enforcer.running().enforce(violation.get());
        }
    }

    // A read can't be retried from the middle of its stream, and a plan value doesn't change when
    // read again, so these checks can only stop.
    static <S> Validator<S> stopsOnly(Validator<S> validator) {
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
