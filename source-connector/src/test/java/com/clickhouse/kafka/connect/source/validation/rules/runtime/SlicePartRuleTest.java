package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** A key slice is read from its part as inserted only if that is the part its plan was cut from. */
class SlicePartRuleTest {

    private static final String P = "202611";
    private static final String PLANNED = P + "_41_41_0";

    private static final Plan SLICE_PLAN =
            Plan.of(
                    P,
                    0,
                    0,
                    IntervalSet.of(41),
                    List.of(List.of("id", "UInt64")),
                    List.of(
                            PlanUnit.tile(0, KeyRange.all(), 10),
                            PlanUnit.tile(1, KeyRange.all(), 10)),
                    Map.of(PLANNED, "h41"));

    private static Optional<Violation> check(Part part) {
        return new SlicePartRule().check(new SliceRead(SLICE_PLAN, 41, part));
    }

    private static Violation reuse(Part part) {
        Violation violation = check(part).orElseThrow();
        assertEquals("runtime.slice-part-as-planned", violation.ruleId());
        assertEquals(ReasonCode.REUSE, violation.reason());
        assertTrue(violation.message().contains("block 41 of partition " + P), violation.message());
        return violation;
    }

    @Test
    void thePlannedPartUnchangedPasses() {
        assertEquals(Optional.empty(), check(new Part(PLANNED, P, 41, 41, 0, 20, "h41")));
    }

    @Test
    void thePlannedNameWithAnotherHashStops() {
        String message = reuse(new Part(PLANNED, P, 41, 41, 0, 20, "other")).message();
        assertTrue(message.contains("h41") && message.contains("other"), message);
    }

    // the plan was cut from a mutated part: an insert at that block now can only be a new one
    @Test
    void aPartAsInsertedThePlanDidNotSeeStops() {
        Plan mutated =
                Plan.of(
                        P,
                        0,
                        0,
                        IntervalSet.of(41),
                        List.of(List.of("id", "UInt64")),
                        SLICE_PLAN.units(),
                        Map.of(PLANNED + "_7", "m41"));
        Optional<Violation> violation =
                new SlicePartRule()
                        .check(
                                new SliceRead(
                                        mutated, 41, new Part(PLANNED, P, 41, 41, 0, 20, "h41")));
        assertTrue(violation.isPresent());
    }

    // a merge or a mutation holds the block: the plan's fingerprint can't be compared with it
    @Test
    void aHoldingPartIsNotCompared() {
        assertEquals(Optional.empty(), check(new Part(P + "_1_90_1", P, 1, 90, 1, 200, "m")));
        assertEquals(
                Optional.empty(), check(new Part(PLANNED + "_7", P, 41, 41, 0, 20, "mutated")));
    }
}
