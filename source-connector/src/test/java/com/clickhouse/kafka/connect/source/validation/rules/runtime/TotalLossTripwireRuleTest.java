package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class TotalLossTripwireRuleTest {

    private static Optional<Violation> check(long epoch, OptionalLong inTopic, boolean committed) {
        return new TotalLossTripwireRule()
                .check(new FreshStart("shop.orders", epoch, inTopic, committed));
    }

    @Test
    void offsetsLostUnderRecordsOfThisEpochStop() {
        Violation violation = check(2, OptionalLong.of(2), false).orElseThrow();
        assertEquals(ReasonCode.IDENTITY, violation.reason());
        assertTrue(violation.message().contains("raise epoch above 2"), violation.message());
        assertTrue(check(2, OptionalLong.of(7), false).isPresent(), "a later epoch too");
    }

    @Test
    void aFirstStartOverAnEmptyTopicPasses() {
        assertEquals(Optional.empty(), check(0, OptionalLong.empty(), false));
    }

    @Test
    void aResetThatRaisedTheEpochPasses() {
        assertEquals(Optional.empty(), check(3, OptionalLong.of(2), false));
    }

    @Test
    void committedProgressPasses() {
        assertEquals(Optional.empty(), check(2, OptionalLong.of(2), true));
    }
}
