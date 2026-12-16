package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.read.QueryInput;
import java.util.List;
import java.util.Optional;

/** Checks the values a unit brings from the stored plan before they reach the query. */
final class ValidatedUnitSource implements UnitSource {

    private final UnitSource reads;
    private final Validator<QueryInput> queryInput;
    private final List<String> sortKey;

    ValidatedUnitSource(UnitSource reads, Validators validators, List<String> sortKey) {
        this.reads = reads;
        this.queryInput = ValidatedReads.stopsOnly(validators.get(ValidatorKey.QUERY_INPUT));
        this.sortKey = List.copyOf(sortKey);
    }

    @Override
    public ReadResult read(ReadUnit unit) {
        Optional<Violation> problem = queryInput.firstViolation(new QueryInput(unit, sortKey));
        if (problem.isPresent()) {
            Enforcer.running().enforce(problem.get());
        }
        return reads.read(unit);
    }
}
