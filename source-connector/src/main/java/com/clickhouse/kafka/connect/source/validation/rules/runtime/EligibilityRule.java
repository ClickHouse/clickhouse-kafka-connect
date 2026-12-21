package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

/**
 * The start-time table checks, run again on each cycle (hld-v4 §8.7 {@code SETTINGS}): the table
 * still exists, its engine and database are still eligible, and both block settings are still on. A
 * merge with a block setting off relabels rows already sent, so the task stops at once.
 */
final class EligibilityRule extends AbstractRule<PollCycle> {

    private final Validator<TableSnapshot> tableChecks;

    EligibilityRule(Validator<TableSnapshot> tableChecks) {
        super(
                "runtime.eligibility",
                Checkpoint.EACH_POLL,
                Severity.STOP,
                ReasonCode.SETTINGS,
                "the table still passes the table checks: it exists, its engine and database are"
                        + " eligible and both block settings are on");
        this.tableChecks = tableChecks;
    }

    @Override
    public Optional<Violation> check(PollCycle cycle) {
        return tableChecks
                .firstViolation(cycle.table())
                .flatMap(
                        problem ->
                                violation(
                                        "the table isn't eligible any more, so the task stopped: "
                                                + problem.message()));
    }
}
