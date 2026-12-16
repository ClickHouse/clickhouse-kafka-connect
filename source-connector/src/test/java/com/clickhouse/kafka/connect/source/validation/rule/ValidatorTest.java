package com.clickhouse.kafka.connect.source.validation.rule;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ValidatorTest {

    private static Rule<Integer> positive(Severity severity) {
        RuleBuilder<Integer> rule = Rule.<Integer>id("n.positive").at(Checkpoint.ON_START);
        switch (severity) {
            case WARN:
                rule = rule.warn();
                break;
            case STOP:
                rule = rule.stop(ReasonCode.SETTINGS);
                break;
            default:
                rule = rule.refuse(ReasonCode.SETTINGS);
        }
        return rule.describe("the number is positive")
                .when(n -> n <= 0)
                .message(n -> n + " isn't positive");
    }

    private static final Rule<Integer> EVEN =
            Rule.<Integer>id("n.even")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("the number is even")
                    .when(n -> n % 2 != 0)
                    .message(n -> n + " is odd");

    private static List<String> ids(ValidationReport report) {
        return report.violations().stream().map(Violation::ruleId).collect(Collectors.toList());
    }

    @Test
    void allReportsEveryProblemInOrder() {
        Validator<Integer> v = Validator.all(positive(Severity.REFUSE), EVEN);
        assertEquals(List.of("n.positive", "n.even"), ids(v.validate(-3)));
        assertTrue(v.validate(4).isClean());
        assertEquals("-3 isn't positive", v.validate(-3).violations().get(0).message());
    }

    @Test
    void firstStopsAtTheFirstProblem() {
        Validator<Integer> v = Validator.first(positive(Severity.STOP), EVEN);
        assertEquals(List.of("n.positive"), ids(v.validate(-3)));
        assertEquals(Optional.empty(), v.firstViolation(4));
        assertEquals("n.even", v.firstViolation(3).orElseThrow().ruleId());
    }

    @Test
    void aCleanSubjectAllocatesNoReport() {
        Validator<Integer> v = Validator.first(positive(Severity.STOP), EVEN);
        assertSame(ValidationReport.clean(), v.validate(4));
    }

    @Test
    void warningsBelongToAllValidatorsOnly() {
        assertThrows(
                IllegalArgumentException.class, () -> Validator.first(positive(Severity.WARN)));
        Validator<Integer> all = Validator.all(positive(Severity.WARN), EVEN);
        ValidationReport report = all.validate(-3);
        assertEquals(List.of("n.positive", "n.even"), ids(report));
        assertEquals(Severity.WARN, report.violations().get(0).severity());
        assertEquals(1, report.blocking().size());
    }

    @Test
    void userRulesOnlyAddAndCantReuseAnId() {
        Validator<Integer> v = Validator.all(EVEN);
        Validator<Integer> extended = v.with(List.of(positive(Severity.REFUSE)));
        assertEquals(
                List.of("n.even", "n.positive"),
                extended.rules().stream().map(Rule::id).collect(Collectors.toList()));
        assertThrows(IllegalArgumentException.class, () -> v.with(List.of(EVEN)));
        assertEquals(
                List.of("n.even"), v.rules().stream().map(Rule::id).collect(Collectors.toList()));
    }

    @Test
    void idsAreUniqueInAValidator() {
        assertThrows(IllegalArgumentException.class, () -> Validator.all(EVEN, EVEN));
    }
}
