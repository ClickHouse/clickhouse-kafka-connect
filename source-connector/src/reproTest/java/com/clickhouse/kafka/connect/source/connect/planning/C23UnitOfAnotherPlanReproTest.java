package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * C23: a unit committed under another plan than the one its sweep entry names reads as a stale
 * task, not as {@code IDENTITY}, so the connector, its running check and the task each accept the
 * offsets in turn and the task waits forever.
 *
 * <p>Scenario (needs an operator offset edit): catch-up round 1 of partition {@code all} has sweep
 * entry [A], plan entry A, unit 0 done under A, and unit 1 done under another plan B. The connector
 * adopts round 1 by name ({@code PlanAdoption.namedPlans} never looks at unit values), its running
 * check settles the sweep, and the task holding A finds unit 1 under B only as a "mismatch" in
 * {@code OffsetStore.read}, so it goes stale; the next {@code taskConfigs} adopts A again. I-15
 * says two committed plans for one (p, sw) are an {@code IDENTITY} stop, which the inline-hash path
 * of {@code PlanAdoption.committedHashes} already raises. One of the three steps must raise it.
 *
 * <p>Fails until C23 is fixed.
 */
class C23UnitOfAnotherPlanReproTest {

    private static final String TABLE = "shop.orders";
    private static final String PARTITION = "all";
    private static final int ROUND = 1;

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();

    private static Map<String, String> props() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("max.rows.per.transaction", "1000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
    }

    @Test
    void aUnitCommittedUnderAnotherPlanThanItsSweepEntryNamesIsAnIdentityStop() {
        Plan named = round(10);
        Plan other = round(11);
        StoredPlan a = StoredPlan.of(named);
        StoredPlan b = StoredPlan.of(other);
        offsets.commit(
                OffsetKeys.plan(TABLE, PARTITION, ROUND, 0, a.hash()), OffsetCodec.encode(a));
        offsets.commit(
                OffsetKeys.sweep(TABLE, PARTITION, ROUND), OffsetCodec.encodeSweep(List.of(a)));
        offsets.commit(
                OffsetKeys.unit(TABLE, PARTITION, ROUND, 0, 0),
                OffsetCodec.encode(UnitProgress.done(a.hash(), 10)));
        // the operator's edit: unit 1 of the same (p, sw, pi) under plan B
        offsets.commit(
                OffsetKeys.unit(TABLE, PARTITION, ROUND, 0, 1),
                OffsetCodec.encode(UnitProgress.done(b.hash(), 10)));
        metadata.parts.add(new Part("all_20_29_1", PARTITION, 20, 29, 1, 20, "h"));
        Map<String, String> props = props();
        TaskConfigPlanner connector =
                new TaskConfigPlanner(
                        new SourceConfig(props),
                        metadata,
                        offsets,
                        Validators.builtIn(),
                        System::currentTimeMillis);

        String seen;
        try {
            // the connector adopts the round, its check runs, and the task reads after fencing
            TaskAssignment task = TaskConfigs.decode(connector.taskConfigs(props, 1).get(0));
            Optional<String> reason = connector.reconfigurationReason();
            OffsetsView view = OffsetStore.read(offsets, TABLE, task);
            seen =
                    "the connector handed out "
                            + task.heldPlans().size()
                            + " plan(s) of round "
                            + ROUND
                            + ", its check said "
                            + reason
                            + ", and the task only went stale on "
                            + view.mismatches();
        } catch (IdentityConflictException expected) {
            return;
        }
        fail(
                "C23: round "
                        + ROUND
                        + " has units committed under plans "
                        + a.hash()
                        + " and "
                        + b.hash()
                        + " (I-15 IDENTITY), but nothing stopped: "
                        + seen
                        + ", so the task waits forever");
    }

    private static Plan round(long rows) {
        return Plan.of(
                PARTITION,
                ROUND,
                0,
                IntervalSet.range(20, 29),
                List.of(List.of("id", "UInt64")),
                List.of(
                        PlanUnit.tile(0, KeyRange.between(List.of(), false, List.of("5")), rows),
                        PlanUnit.tile(1, KeyRange.between(List.of("5"), false, List.of()), rows)),
                Map.of());
    }
}
