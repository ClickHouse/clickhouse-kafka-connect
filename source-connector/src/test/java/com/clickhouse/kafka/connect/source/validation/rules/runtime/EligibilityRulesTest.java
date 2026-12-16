package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class EligibilityRulesTest {

    private final FakeMetadata metadata = new FakeMetadata();

    private Optional<Violation> check() {
        return Validators.builtIn()
                .get(ValidatorKey.RUNTIME)
                .firstViolation(PollCycle.of(metadata.eligibility(), FakeMetadata.UUID));
    }

    private Violation stop(String ruleId) {
        Violation violation = check().orElseThrow();
        assertEquals(ruleId, violation.ruleId());
        assertEquals(Severity.STOP, violation.severity());
        assertEquals(ReasonCode.SETTINGS, violation.reason());
        return violation;
    }

    @Test
    void anEligibleTablePassesEachCycle() {
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aBlockSettingTurnedOffStops() {
        metadata.settings.put("enable_block_offset_column", "0");
        assertTrue(
                stop("runtime.eligibility").message().contains("enable_block_offset_column = 1"));
    }

    @Test
    void aDroppedTableStops() {
        metadata.drop();
        assertTrue(stop("runtime.eligibility").message().contains("not found"));
    }

    @Test
    void aChangedEngineStops() {
        metadata.recreate("ReplacingMergeTree", FakeMetadata.UUID);
        assertTrue(stop("runtime.eligibility").message().contains("ReplacingMergeTree"));
    }

    @Test
    void aTableCreatedAgainUnderTheSameNameStops() {
        metadata.recreate("MergeTree", "u2");
        String message = stop("runtime.table-identity").message();
        assertTrue(message.contains("u2") && message.contains(FakeMetadata.UUID), message);
    }
}
