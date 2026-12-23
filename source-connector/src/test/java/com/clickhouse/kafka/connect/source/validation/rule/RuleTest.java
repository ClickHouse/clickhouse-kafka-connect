package com.clickhouse.kafka.connect.source.validation.rule;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class RuleTest {

    private static final class NonEmptyRule extends AbstractRule<String> {
        NonEmptyRule(Severity severity, ReasonCode reason) {
            super("s.nonempty", Checkpoint.ON_START, severity, reason, "the string isn't empty");
        }

        @Override
        public Optional<Violation> check(String s) {
            return s.isEmpty() ? violation("set a value") : Optional.empty();
        }
    }

    @Test
    void anAbstractRuleFillsItsViolation() {
        Rule<String> rule = new NonEmptyRule(Severity.REFUSE, ReasonCode.SETTINGS);
        assertEquals(
                new Violation("s.nonempty", Severity.REFUSE, ReasonCode.SETTINGS, "set a value"),
                rule.check("").orElseThrow());
        assertEquals(Optional.empty(), rule.check("x"));
        assertEquals("the string isn't empty", rule.describe());
        assertEquals(Checkpoint.ON_START, rule.checkpoint());
    }

    @Test
    void aWarningCarriesTheWarningReasonAndAStopNeverDoes() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new NonEmptyRule(Severity.WARN, ReasonCode.SETTINGS));
        assertThrows(
                IllegalArgumentException.class,
                () -> new NonEmptyRule(Severity.STOP, ReasonCode.WARNING));
    }

    @Test
    void aBuiltRuleChecksWithItsPredicateAndMessage() {
        Rule<String> rule =
                Rule.<String>id("s.short")
                        .at(Checkpoint.PER_ROW)
                        .stop(ReasonCode.RANGE_CHECK)
                        .describe("the string is short")
                        .when(s -> s.length() > 3)
                        .message(s -> s + " is too long");
        assertEquals("abcd is too long", rule.check("abcd").orElseThrow().message());
        assertEquals(Severity.STOP, rule.severity());
        assertEquals(ReasonCode.RANGE_CHECK, rule.reason());
        assertEquals(Optional.empty(), rule.check("abc"));
    }

    @Test
    void aWarnRuleNeedsNoReason() {
        Rule<String> rule =
                Rule.<String>id("s.lower")
                        .at(Checkpoint.ON_START)
                        .warn()
                        .describe("the string is lower case")
                        .when(s -> !s.equals(s.toLowerCase()))
                        .message(s -> s + " has capitals");
        assertEquals(ReasonCode.WARNING, rule.reason());
    }

    @Test
    void anIncompleteRuleIsRefusedWhenBuilt() {
        assertThrows(
                NullPointerException.class,
                () -> Rule.<String>id("s.x").describe("x").when(String::isEmpty).message(s -> s));
        assertThrows(
                NullPointerException.class,
                () ->
                        Rule.<String>id("s.x")
                                .at(Checkpoint.ON_START)
                                .refuse(ReasonCode.SETTINGS)
                                .describe("x")
                                .message(s -> s));
    }
}
