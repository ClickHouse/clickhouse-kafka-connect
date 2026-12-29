package com.clickhouse.kafka.connect.source.validation.rule;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.Optional;

/**
 * One named check on a subject. Rules only detect; the caller decides what a violation does, from
 * its severity.
 *
 * @param <S> what the rule checks
 */
public interface Rule<S> {

    /** Stable, as {@code stage.condition}; used in logs, metrics, docs and tests. */
    String id();

    Checkpoint checkpoint();

    Severity severity();

    ReasonCode reason();

    /** One line for the rules page. */
    String describe();

    /** Empty when the subject passes. */
    Optional<Violation> check(S subject);

    /** Starts a one-line rule; longer or stateful rules extend {@link AbstractRule}. */
    static <S> RuleBuilder<S> id(String id) {
        return new RuleBuilder<>(id);
    }
}
