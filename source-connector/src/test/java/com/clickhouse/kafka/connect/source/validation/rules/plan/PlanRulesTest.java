package com.clickhouse.kafka.connect.source.validation.rules.plan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class PlanRulesTest {

    private static Plan plan(IntervalSet closed, long rows) {
        return Plan.of(
                "all",
                0,
                0,
                closed,
                List.of(List.of("id", "UInt64")),
                List.of(PlanUnit.tile(0, KeyRange.all(), rows)),
                Map.of());
    }

    private static List<String> ids(PlannedPlan subject) {
        return PlanRules.plan().validate(subject).violations().stream()
                .map(Violation::ruleId)
                .collect(Collectors.toList());
    }

    @Test
    void aReadablePlanPasses() {
        assertEquals(
                List.of(),
                ids(new PlannedPlan(plan(IntervalSet.parse("1-10"), 900), 1_000, 5_000, 262_144)));
    }

    @Test
    void aClosedSetOverTheRangeCapIsRefused() {
        long[] blocks = new long[1_001];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = 2L * i;
        }
        assertEquals(
                List.of("planning.closed-set-cap"),
                ids(new PlannedPlan(plan(IntervalSet.of(blocks), 10), 1_000, 5_000, 262_144)));
    }

    @Test
    void aUnitAboveWIsAWarning() {
        PlannedPlan hot =
                new PlannedPlan(plan(IntervalSet.parse("1-10"), 2_700), 1_000, 5_000, 262_144);
        assertEquals(List.of("planning.unit-row-limit"), ids(hot));
        assertEquals(Severity.WARN, PlanRules.plan().validate(hot).violations().get(0).severity());
    }

    @Test
    void anEntryOverTheOffsetCapIsRefused() {
        assertEquals(
                List.of("planning.entry-size"),
                ids(new PlannedPlan(plan(IntervalSet.parse("1-10"), 10), 1_000, 300_000, 262_144)));
    }

    @Test
    void aTaskConfigOverTheRecordLimitIsRefusedWithBothFixes() {
        List<Violation> refused =
                PlanRules.taskConfig()
                        .validate(new PlannedTaskConfig(2, 4, 950_000, 921_600))
                        .violations();
        assertEquals(1, refused.size());
        assertEquals("planning.task-config-size", refused.get(0).ruleId());
        assertEquals(Severity.REFUSE, refused.get(0).severity());
        assertTrue(refused.get(0).message().contains("tasks.max"), refused.get(0).message());
        assertEquals(
                List.of(),
                PlanRules.taskConfig()
                        .validate(new PlannedTaskConfig(2, 4, 921_600, 921_600))
                        .violations());
    }
}
