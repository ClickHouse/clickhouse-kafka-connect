package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.error.Stops;
import com.clickhouse.kafka.connect.source.model.port.TaskEvents;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Turns violations into what they do: the only place a severity becomes an action. */
public final class Enforcer {

    private static final Logger LOG = LoggerFactory.getLogger(Enforcer.class);

    private static final String FIX_SEPARATOR = "; ";

    private static final Enforcer AT_START = new Enforcer(true, TaskEvents.NONE);
    private static final Enforcer RUNNING = new Enforcer(false, TaskEvents.NONE);

    private final boolean atStart;
    private final TaskEvents events;

    private Enforcer(boolean atStart, TaskEvents events) {
        this.atStart = atStart;
        this.events = events;
    }

    /** Refuses with every problem and its fix; warnings are logged. */
    public static Enforcer atStart() {
        return AT_START;
    }

    /** As {@link #atStart()}, reporting each problem's rule id to {@code events} first. */
    public static Enforcer atStart(TaskEvents events) {
        return new Enforcer(true, events);
    }

    /** Stops at the first problem with its reason code; a retry goes back to the caller. */
    public static Enforcer running() {
        return RUNNING;
    }

    /** As {@link #running()}, reporting each problem's rule id to {@code events} first. */
    public static Enforcer running(TaskEvents events) {
        return new Enforcer(false, events);
    }

    /**
     * @return the violation to read again for, when it's a {@link Severity#RETRY} while running
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException for a blocking
     *     violation
     */
    public Optional<Violation> enforce(ValidationReport report) {
        if (report.isClean()) {
            return Optional.empty();
        }
        report.violations().forEach(v -> events.violation(v.ruleId()));
        report.violations().stream().filter(v -> !v.severity().blocks()).forEach(Enforcer::warn);
        List<Violation> blocking = report.blocking();
        if (blocking.isEmpty()) {
            return Optional.empty();
        }
        if (atStart) {
            throw Stops.of(
                    blocking.get(0).reason(),
                    blocking.stream()
                            .map(Violation::message)
                            .collect(Collectors.joining(FIX_SEPARATOR)));
        }
        // a stop outranks a retry: reading again can't fix what a stop found
        for (Violation violation : blocking) {
            if (violation.severity() != Severity.RETRY) {
                return act(violation);
            }
        }
        return act(blocking.get(0));
    }

    /** One violation, as {@link #enforce(ValidationReport)} would treat it. */
    public Optional<Violation> enforce(Violation violation) {
        events.violation(violation.ruleId());
        return act(violation);
    }

    private Optional<Violation> act(Violation violation) {
        switch (violation.severity()) {
            case WARN:
                warn(violation);
                return Optional.empty();
            case RETRY:
                if (!atStart) {
                    return Optional.of(violation);
                }
                throw Stops.of(violation.reason(), violation.message());
            case REFUSE:
            case STOP:
                throw Stops.of(violation.reason(), violation.message());
            default:
                throw new IllegalStateException("no action for " + violation.severity());
        }
    }

    /**
     * The blocking problems by the setting {@code validate()} shows them against; warnings are
     * logged.
     */
    public static Map<String, List<String>> forConfig(
            ValidationReport report, Function<String, String> settingOfRule) {
        Map<String, List<String>> errors = new LinkedHashMap<>();
        for (Violation violation : report.violations()) {
            if (violation.severity().blocks()) {
                errors.computeIfAbsent(
                                settingOfRule.apply(violation.ruleId()), k -> new ArrayList<>())
                        .add(violation.message());
            } else {
                warn(violation);
            }
        }
        return errors;
    }

    private static void warn(Violation violation) {
        LOG.warn("{}: {}", violation.ruleId(), violation.message());
    }
}
