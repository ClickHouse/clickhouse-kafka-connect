package com.clickhouse.kafka.connect.source.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.port.RecordedEvents;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class EnforcerTest {

    private static Violation refuse(String id, String message) {
        return new Violation(id, Severity.REFUSE, ReasonCode.SETTINGS, message);
    }

    private static final Violation WARNING =
            new Violation("w.slow", Severity.WARN, ReasonCode.WARNING, "slow");
    private static final Violation RETRY =
            new Violation(
                    "r.missing", Severity.RETRY, ReasonCode.RANGE_CHECK, "blocks 3-4 missing");
    private static final Violation STOP =
            new Violation("s.dup", Severity.STOP, ReasonCode.IDENTITY, "row came back twice");

    @Test
    void atStartRefusesWithEveryFixUnderTheFirstReason() {
        ValidationReport report =
                ValidationReport.of(List.of(refuse("a", "fix a"), WARNING, refuse("b", "fix b")));
        SourceConnectorException e =
                assertThrows(
                        IneligibleTableException.class, () -> Enforcer.atStart().enforce(report));
        assertEquals("[SETTINGS] fix a; fix b", e.getMessage());
    }

    @Test
    void warningsAloneNeverStop() {
        ValidationReport report = ValidationReport.of(List.of(WARNING));
        assertEquals(Optional.empty(), Enforcer.atStart().enforce(report));
        assertEquals(Optional.empty(), Enforcer.running().enforce(report));
    }

    @Test
    void runningStopsAtTheFirstProblemWithItsOwnReason() {
        ValidationReport report = ValidationReport.of(List.of(STOP, refuse("a", "fix a")));
        SourceConnectorException e =
                assertThrows(
                        IdentityConflictException.class, () -> Enforcer.running().enforce(report));
        assertEquals("[IDENTITY] row came back twice", e.getMessage());
    }

    @Test
    void aRetryGoesBackToTheCallerWhileRunningButRefusesAtStart() {
        assertEquals(Optional.of(RETRY), Enforcer.running().enforce(RETRY));
        assertThrows(IncompleteReadException.class, () -> Enforcer.atStart().enforce(RETRY));
    }

    @Test
    void configErrorsAreGroupedBySettingWithoutWarnings() {
        ValidationReport report =
                ValidationReport.of(
                        List.of(
                                refuse("a", "fix a"),
                                WARNING,
                                refuse("b", "fix b"),
                                refuse("c", "fix c")));
        Map<String, List<String>> errors =
                Enforcer.forConfig(report, id -> id.equals("c") ? "y" : "x");
        assertEquals(Map.of("x", List.of("fix a", "fix b"), "y", List.of("fix c")), errors);
        assertEquals(List.of("x", "y"), List.copyOf(errors.keySet()));
    }

    @Test
    void aStopAfterARetryStillStops() {
        ValidationReport report = ValidationReport.of(List.of(RETRY, STOP));
        assertThrows(IdentityConflictException.class, () -> Enforcer.running().enforce(report));
    }

    @Test
    void everyProblemIsReportedByItsRuleIdBeforeItActs() {
        RecordedEvents events = new RecordedEvents();
        Enforcer.running(events).enforce(WARNING);
        Enforcer.running(events).enforce(RETRY);
        assertThrows(IdentityConflictException.class, () -> Enforcer.running(events).enforce(STOP));
        assertThrows(
                IneligibleTableException.class,
                () ->
                        Enforcer.atStart(events)
                                .enforce(ValidationReport.of(List.of(WARNING, refuse("a", "x")))));
        assertEquals(
                List.of(
                        "violation w.slow",
                        "violation r.missing",
                        "violation s.dup",
                        "violation w.slow",
                        "violation a"),
                events.lines());
    }
}
