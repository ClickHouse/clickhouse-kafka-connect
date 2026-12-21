package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * C12: an uncommitted catch-up round whose every non-empty tile reads fewer than 3 rows waits
 * forever, and its blocks never reach the slots. A round is always named by a sweep entry (R28), so
 * its first committed tile needs 3 records (plan entry, sweep entry, done); {@code TaskLoop.send}
 * postpones a 1- or 2-row tile until the sweep is committed, an empty tile commits nothing, so no
 * task ever commits the round. The connector hands the same round out again in every generation
 * ({@code CatchUpPlanning.known} keeps a round nothing was committed of, {@code untouched}), its
 * closed set keeps the blocks away from the slots, and nothing asks for new task configs.
 *
 * <p>Scenario (allowed settings, {@code catchup.min.blocks=1}, {@code catchup.round.min.rows=1}):
 * the snapshot of block 1 is committed, then a 1-row insert (block 2) is cut into round 1: an empty
 * tile below its key and a 1-row tile from it. Nothing of the round is ever committed. After an
 * hour of the connector's periodic checks, the stalled round must have been given up: a check asks
 * for new configs, and the next generation hands out no round, so block 2 is its slot's again.
 *
 * <p>Fails until C12 is fixed.
 */
class C12ShortRoundWaitsForeverReproTest {

    private static final String TABLE = "shop.orders";
    private static final long HOUR_MS = 3_600_000;
    private static final long CHECK_INTERVAL_MS = 5_000;

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();
    private final Map<String, String> props = new HashMap<>();
    private long now;
    private TaskConfigPlanner parts;

    @Test
    void aRoundThatCanNeverCommitIsGivenBackToTheSlots() {
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("mode", "snapshot_then_incremental");
        props.put("max.rows.per.transaction", "1000");
        props.put("catchup.min.blocks", "1");
        props.put("catchup.round.min.rows", "1");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        parts =
                new TaskConfigPlanner(
                        new SourceConfig(props),
                        metadata,
                        offsets,
                        Validators.builtIn(),
                        () -> now);

        part(1, 1_000);
        Plan snapshot = handedOut().get(0);
        commitSnapshotUnit(snapshot);
        part(2, 1);
        now += 60_000;
        List<Plan> first = rounds(handedOut());
        assertEquals(1, first.size(), "setup: block 2 is cut into round 1");
        assertEquals(IntervalSet.of(2), first.get(0).closedSet(), "setup");
        assertEquals(
                List.of(0L, 1L),
                first.get(0).units().stream()
                        .map(u -> u.estimatedRows())
                        .collect(Collectors.toList()),
                "setup: an empty tile and a 1-row tile, too few records to carry the round");

        // the tasks keep postponing the 1-row tile: nothing is committed; the connector checks
        Optional<String> asked = Optional.empty();
        for (long t = 0; t < HOUR_MS && asked.isEmpty(); t += CHECK_INTERVAL_MS) {
            now += CHECK_INTERVAL_MS;
            asked = parts.planStatus().reason();
        }
        List<Plan> later = rounds(handedOut());
        IntervalSet closed = assignments().get(0).closedSets().get("all");
        assertTrue(
                asked.isPresent() && later.isEmpty() && IntervalSet.of(1).equals(closed),
                "C12: round 1 committed nothing for an hour (its only non-empty tile reads 1 row,"
                        + " too few to carry plan + sweep entry + done), yet no check asked for new"
                        + " configs ("
                        + asked
                        + ") and the next generation hands it out again ("
                        + later.stream().map(p -> "round " + p.sweep()).collect(Collectors.toList())
                        + ", closed set "
                        + closed
                        + "): block 2 never reaches its slot");
    }

    private void part(long block, long rows) {
        String name = "all_" + block + "_" + block + "_0";
        metadata.parts.add(new Part(name, "all", block, block, 0, rows, "h" + name));
        metadata.marks.add(new Mark(name, rows, Optional.of(List.of(Long.toString(block * 100)))));
    }

    private void commitSnapshotUnit(Plan plan) {
        StoredPlan stored = StoredPlan.of(plan);
        offsets.commit(
                OffsetKeys.plan(TABLE, plan.partition(), plan.sweep(), 0, stored.hash()),
                OffsetCodec.encode(stored));
        for (int unit = 0; unit < plan.units().size(); unit++) {
            offsets.commit(
                    OffsetKeys.unit(TABLE, plan.partition(), plan.sweep(), 0, unit),
                    OffsetCodec.encode(UnitProgress.done(stored.hash(), 100)));
        }
    }

    private List<TaskAssignment> assignments() {
        return parts.taskConfigs(props, 1).stream()
                .map(TaskConfigs::decode)
                .collect(Collectors.toList());
    }

    private List<Plan> handedOut() {
        List<Plan> plans = new ArrayList<>();
        for (TaskAssignment task : assignments()) {
            for (Plan plan : task.heldPlans()) {
                if (!plans.contains(plan)) {
                    plans.add(plan);
                }
            }
        }
        return plans;
    }

    private static List<Plan> rounds(List<Plan> plans) {
        return plans.stream().filter(p -> Plan.isRound(p.sweep())).collect(Collectors.toList());
    }
}
