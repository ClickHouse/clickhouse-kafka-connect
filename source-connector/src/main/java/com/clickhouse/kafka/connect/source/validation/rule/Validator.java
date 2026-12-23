package com.clickhouse.kafka.connect.source.validation.rule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * An ordered set of rules for one subject. An {@link #all} validator reports every problem, for
 * start-time checks; a {@link #first} validator stops at the first, for running checks.
 */
public final class Validator<S> {

    private enum Mode {
        ALL,
        FIRST
    }

    private final Mode mode;
    private final List<Rule<S>> rules;

    private Validator(Mode mode, List<Rule<S>> rules) {
        Set<String> ids = new HashSet<>();
        for (Rule<S> rule : rules) {
            // a user rule may implement Rule directly, without AbstractRule's checks
            Severity severity = Objects.requireNonNull(rule.severity(), rule.id() + ": severity");
            if (severity.blocks() != Objects.requireNonNull(rule.reason(), rule.id()).isStop()) {
                throw new IllegalArgumentException(
                        rule.id()
                                + ": a "
                                + severity
                                + " rule can't carry reason "
                                + rule.reason());
            }
            if (!ids.add(rule.id())) {
                throw new IllegalArgumentException("rule " + rule.id() + " is already registered");
            }
            if (mode == Mode.FIRST && !rule.severity().blocks()) {
                // a warning would hide the rules after it
                throw new IllegalArgumentException(
                        "rule " + rule.id() + " warns; warnings belong in an all() validator");
            }
        }
        this.mode = mode;
        this.rules = List.copyOf(rules);
    }

    @SafeVarargs
    @SuppressWarnings("varargs") // the array only reaches List.of, which copies it
    public static <S> Validator<S> all(Rule<S>... rules) {
        return new Validator<>(Mode.ALL, List.of(rules));
    }

    @SafeVarargs
    @SuppressWarnings("varargs") // the array only reaches List.of, which copies it
    public static <S> Validator<S> first(Rule<S>... rules) {
        return new Validator<>(Mode.FIRST, List.of(rules));
    }

    public List<Rule<S>> rules() {
        return rules;
    }

    public ValidationReport validate(S subject) {
        if (mode == Mode.FIRST) {
            return firstViolation(subject)
                    .map(v -> ValidationReport.of(List.of(v)))
                    .orElse(ValidationReport.clean());
        }
        List<Violation> found = new ArrayList<>();
        for (Rule<S> rule : rules) {
            rule.check(subject).ifPresent(found::add);
        }
        return ValidationReport.of(found);
    }

    /** The first rule the subject breaks; allocates nothing when it passes. */
    public Optional<Violation> firstViolation(S subject) {
        // indexed: an iterator per call would allocate on every row
        for (int i = 0; i < rules.size(); i++) {
            Optional<Violation> violation = rules.get(i).check(subject);
            if (violation.isPresent()) {
                return violation;
            }
        }
        return Optional.empty();
    }

    /** These rules plus {@code added}, after them; a built-in can't be replaced or removed. */
    public Validator<S> with(List<? extends Rule<S>> added) {
        List<Rule<S>> combined = new ArrayList<>(rules);
        combined.addAll(added);
        return new Validator<>(mode, combined);
    }
}
