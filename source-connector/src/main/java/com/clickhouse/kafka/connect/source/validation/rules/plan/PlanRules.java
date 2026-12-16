package com.clickhouse.kafka.connect.source.validation.rules.plan;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;

/** The checks a plan passes before it is frozen in the task configs. */
public final class PlanRules {

    static final Rule<PlannedPlan> CLOSED_SET_CAP =
            Rule.<PlannedPlan>id("planning.closed-set-cap")
                    .at(Checkpoint.ON_TASK_CONFIGS)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("a partition's closed set has at most 1,000 block ranges")
                    .when(p -> p.plan().closedSet().rangeCount() > ReadUnit.MAX_CLOSED_SET_RANGES)
                    .message(
                            p ->
                                    "partition "
                                            + p.plan().partition()
                                            + " has "
                                            + p.plan().closedSet().rangeCount()
                                            + " block ranges, more than "
                                            + ReadUnit.MAX_CLOSED_SET_RANGES
                                            + " one read can name; merge its parts (OPTIMIZE TABLE"
                                            + " … PARTITION ID '"
                                            + p.plan().partition()
                                            + "') and restart");

    static final Rule<PlannedPlan> UNIT_ROW_LIMIT =
            Rule.<PlannedPlan>id("planning.unit-row-limit")
                    .at(Checkpoint.ON_TASK_CONFIGS)
                    .warn()
                    .describe("every unit is planned to at most W rows")
                    .when(p -> largest(p) > p.maxRows())
                    .message(
                            p ->
                                    "partition "
                                            + p.plan().partition()
                                            + " has a key value with about "
                                            + largest(p)
                                            + " rows, read in one transaction above"
                                            + " max.rows.per.transaction");

    static final Rule<PlannedPlan> ENTRY_SIZE =
            Rule.<PlannedPlan>id("planning.entry-size")
                    .at(Checkpoint.ON_TASK_CONFIGS)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("a plan's offset entry fits the 256 KiB offset value cap")
                    .when(p -> p.entryBytes() > p.maxEntryBytes())
                    .message(
                            p ->
                                    "plan "
                                            + p.plan().index()
                                            + " of partition "
                                            + p.plan().partition()
                                            + " would store "
                                            + p.entryBytes()
                                            + " bytes, more than "
                                            + p.maxEntryBytes());

    static final Rule<PlannedPlan> PLANS_PER_SWEEP =
            Rule.<PlannedPlan>id("planning.plans-per-sweep")
                    .at(Checkpoint.ON_TASK_CONFIGS)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("a partition's snapshot fits 16 plans")
                    .when(p -> p.plan().index() >= Plan.MAX_PLANS_PER_SWEEP)
                    .message(
                            p ->
                                    "partition "
                                            + p.plan().partition()
                                            + " needs more than "
                                            + Plan.MAX_PLANS_PER_SWEEP
                                            + " plans; raise max.rows.per.transaction");

    private PlanRules() {}

    public static Validator<PlannedPlan> plan() {
        return Validator.all(CLOSED_SET_CAP, UNIT_ROW_LIMIT, ENTRY_SIZE, PLANS_PER_SWEEP);
    }

    private static long largest(PlannedPlan p) {
        return p.plan().units().stream().mapToLong(PlanUnit::estimatedRows).max().orElse(0);
    }
}
