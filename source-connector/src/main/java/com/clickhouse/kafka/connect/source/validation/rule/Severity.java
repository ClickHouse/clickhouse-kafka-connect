package com.clickhouse.kafka.connect.source.validation.rule;

/** What a failed rule does. Built-in severities are fixed; a user can't relax them. */
public enum Severity {
    /** Don't start: the connector or task refuses with every fix listed. */
    REFUSE,
    /** Fail the running task with the rule's reason code. */
    STOP,
    /** Hand the problem back to the caller, which reads again. */
    RETRY,
    /** Log and count; carry on. */
    WARN;

    public boolean blocks() {
        return this != WARN;
    }
}
