package com.clickhouse.kafka.connect.source.validation.rule;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.Objects;

/** A failed rule: which one, what it does, and a message that names the fix. */
public final class Violation {

    private final String ruleId;
    private final Severity severity;
    private final ReasonCode reason;
    private final String message;

    public Violation(String ruleId, Severity severity, ReasonCode reason, String message) {
        this.ruleId = Objects.requireNonNull(ruleId, "ruleId");
        this.severity = Objects.requireNonNull(severity, "severity");
        this.reason = Objects.requireNonNull(reason, "reason");
        this.message = Objects.requireNonNull(message, "message");
    }

    public String ruleId() {
        return ruleId;
    }

    public Severity severity() {
        return severity;
    }

    public ReasonCode reason() {
        return reason;
    }

    public String message() {
        return message;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof Violation)) {
            return false;
        }
        Violation other = (Violation) o;
        return ruleId.equals(other.ruleId)
                && severity == other.severity
                && reason == other.reason
                && message.equals(other.message);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ruleId, severity, reason, message);
    }

    @Override
    public String toString() {
        return ruleId + " [" + reason + "] " + message;
    }
}
