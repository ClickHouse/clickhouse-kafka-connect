package com.clickhouse.kafka.connect.source.validation.rule;

import java.util.List;
import java.util.stream.Collectors;

/** The violations one validation found, in rule order. */
public final class ValidationReport {

    private static final ValidationReport CLEAN = new ValidationReport(List.of());

    private final List<Violation> violations;

    private ValidationReport(List<Violation> violations) {
        this.violations = violations;
    }

    public static ValidationReport clean() {
        return CLEAN;
    }

    public static ValidationReport of(List<Violation> violations) {
        return violations.isEmpty() ? CLEAN : new ValidationReport(List.copyOf(violations));
    }

    public boolean isClean() {
        return violations.isEmpty();
    }

    public List<Violation> violations() {
        return violations;
    }

    /** The violations that keep the caller from going on, everything but warnings. */
    public List<Violation> blocking() {
        return violations.stream()
                .filter(v -> v.severity().blocks())
                .collect(Collectors.toUnmodifiableList());
    }

    @Override
    public String toString() {
        return violations.toString();
    }
}
