package com.clickhouse.kafka.connect.source.validation.rule;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.Objects;
import java.util.Optional;

/** The base for rule classes: holds what a rule is, so a subclass writes only {@link #check}. */
public abstract class AbstractRule<S> implements Rule<S> {

    private final String id;
    private final Checkpoint checkpoint;
    private final Severity severity;
    private final ReasonCode reason;
    private final String description;

    protected AbstractRule(
            String id,
            Checkpoint checkpoint,
            Severity severity,
            ReasonCode reason,
            String description) {
        this.id = Objects.requireNonNull(id, "id");
        this.checkpoint = Objects.requireNonNull(checkpoint, "checkpoint");
        this.severity = Objects.requireNonNull(severity, "severity");
        this.reason = Objects.requireNonNull(reason, "reason");
        this.description = Objects.requireNonNull(description, "description");
        if (severity.blocks() != reason.isStop()) {
            throw new IllegalArgumentException(
                    id + ": a " + severity + " rule can't carry reason " + reason);
        }
    }

    @Override
    public final String id() {
        return id;
    }

    @Override
    public final Checkpoint checkpoint() {
        return checkpoint;
    }

    @Override
    public final Severity severity() {
        return severity;
    }

    @Override
    public final ReasonCode reason() {
        return reason;
    }

    @Override
    public final String describe() {
        return description;
    }

    /** A violation of this rule; {@code message} names the fix. */
    protected final Optional<Violation> violation(String message) {
        return Optional.of(new Violation(id, severity, reason, message));
    }

    @Override
    public String toString() {
        return id;
    }
}
