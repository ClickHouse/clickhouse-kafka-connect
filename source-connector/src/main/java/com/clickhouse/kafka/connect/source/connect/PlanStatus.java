package com.clickhouse.kafka.connect.source.connect;

import java.util.Objects;
import java.util.Optional;

/**
 * One check of the handed-out plans: which generation of task configs it checked, and why those
 * tasks need new configs, if they do. Both come from the same generation.
 */
public final class PlanStatus {

    private final int generation;
    private final Optional<String> reason;

    PlanStatus(int generation, Optional<String> reason) {
        this.generation = generation;
        this.reason = Objects.requireNonNull(reason);
    }

    /** How many times task configs were handed out before the checked ones, plus one. */
    public int generation() {
        return generation;
    }

    /** Why the checked generation's tasks need new configs, if they do. */
    public Optional<String> reason() {
        return reason;
    }
}
