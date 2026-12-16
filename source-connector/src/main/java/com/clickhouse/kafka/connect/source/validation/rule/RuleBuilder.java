package com.clickhouse.kafka.connect.source.validation.rule;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Builds a one-line rule: {@code Rule.<T>id("table.engine").at(ON_START).refuse(SETTINGS)
 * .describe(..).when(..).message(..)}.
 */
public final class RuleBuilder<S> {

    private final String id;
    private Checkpoint checkpoint;
    private Severity severity;
    private ReasonCode reason;
    private String description;
    private Predicate<? super S> fails;

    RuleBuilder(String id) {
        this.id = id;
    }

    public RuleBuilder<S> at(Checkpoint checkpoint) {
        this.checkpoint = checkpoint;
        return this;
    }

    public RuleBuilder<S> refuse(ReasonCode reason) {
        return severity(Severity.REFUSE, reason);
    }

    public RuleBuilder<S> stop(ReasonCode reason) {
        return severity(Severity.STOP, reason);
    }

    public RuleBuilder<S> retry(ReasonCode reason) {
        return severity(Severity.RETRY, reason);
    }

    public RuleBuilder<S> warn() {
        return severity(Severity.WARN, ReasonCode.WARNING);
    }

    public RuleBuilder<S> describe(String description) {
        this.description = description;
        return this;
    }

    /** The condition under which the subject fails. */
    public RuleBuilder<S> when(Predicate<? super S> fails) {
        this.fails = fails;
        return this;
    }

    /** Finishes the rule; {@code message} names the fix for a failing subject. */
    public Rule<S> message(Function<? super S, String> message) {
        return new BuiltRule<>(this, Objects.requireNonNull(message, "message"));
    }

    private RuleBuilder<S> severity(Severity severity, ReasonCode reason) {
        this.severity = severity;
        this.reason = reason;
        return this;
    }

    private static final class BuiltRule<S> extends AbstractRule<S> {
        private final Predicate<? super S> fails;
        private final Function<? super S, String> message;

        BuiltRule(RuleBuilder<S> b, Function<? super S, String> message) {
            super(b.id, b.checkpoint, b.severity, b.reason, b.description);
            this.fails = Objects.requireNonNull(b.fails, b.id + ": when");
            this.message = message;
        }

        @Override
        public Optional<Violation> check(S subject) {
            return fails.test(subject) ? violation(message.apply(subject)) : Optional.empty();
        }
    }
}
