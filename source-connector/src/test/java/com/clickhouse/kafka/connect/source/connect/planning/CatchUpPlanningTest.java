package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StartSet;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The connector's catch-up rounds: when they're planned, handed out again, and corrected. */
class CatchUpPlanningTest {

    private static final String TABLE = "shop.orders";

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();
    private long now;
    private final Map<String, String> props = props("snapshot_then_incremental");
    private TaskConfigPlanner parts = connector(props);

    private static Map<String, String> props(String mode) {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("mode", mode);
        props.put("max.rows.per.transaction", "1000");
        // 64 blocks of 1,000 rows are a large backlog here
        props.put("catchup.round.min.rows", "50000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
    }

    private TaskConfigPlanner connector(Map<String, String> props) {
        return new TaskConfigPlanner(
                new SourceConfig(props), metadata, offsets, Validators.builtIn(), () -> now);
    }

    // a fresh part of one block, with ten granules of 100 rows
    private void part(long block) {
        String name = "all_" + block + "_" + block + "_0";
        metadata.parts.add(new Part(name, "all", block, block, 0, 1_000, "h" + name));
        for (long k = 0; k < 10; k++) {
            metadata.marks.add(
                    new Mark(name, 100, Optional.of(List.of(Long.toString(block * 100 + k)))));
        }
    }

    private void parts(long from, long to) {
        for (long b = from; b <= to; b++) {
            part(b);
        }
    }

    private List<TaskAssignment> assignments(int tasks) {
        return parts.taskConfigs(props, tasks).stream()
                .map(TaskConfigs::decode)
                .collect(Collectors.toList());
    }

    private List<Plan> handedOut(int tasks) {
        List<Plan> plans = new ArrayList<>();
        for (TaskAssignment task : assignments(tasks)) {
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

    private void commitUnit(Plan plan, int unit) {
        StoredPlan stored = StoredPlan.of(plan);
        offsets.commit(
                OffsetKeys.plan(TABLE, plan.partition(), plan.sweep(), 0, stored.hash()),
                OffsetCodec.encode(stored));
        if (Plan.isRound(plan.sweep())) {
            offsets.commit(
                    OffsetKeys.sweep(TABLE, plan.partition(), plan.sweep()),
                    OffsetCodec.encodeSweep(List.of(stored)));
        }
        offsets.commit(
                OffsetKeys.unit(TABLE, plan.partition(), plan.sweep(), 0, unit),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 100)));
    }

    private void slotDelivered(long block) {
        int slot = Slots.slotOf(block);
        SlotProgress progress =
                OffsetStore.slot(offsets, TABLE, "all", slot).withBlock(block, IntervalSet.empty());
        offsets.commit(OffsetKeys.slot(TABLE, "all", slot), OffsetCodec.encode(progress));
    }

    // the snapshot of block 1 is committed; what comes after is the slots'
    private void snapshotDone() {
        part(1);
        commitUnit(handedOut(1).get(0), 0);
    }

    @Test
    void aLargeBacklogBecomesOneRoundSpreadOverAllTasks() {
        snapshotDone();
        parts(2, 65);
        List<TaskAssignment> tasks = assignments(4);
        List<Plan> rounds = rounds(handedOut(4));
        assertEquals(1, rounds.size());
        Plan round = rounds.get(0);
        assertEquals(1, round.sweep());
        assertEquals(IntervalSet.range(2, 65), round.closedSet());
        for (TaskAssignment task : tasks) {
            assertTrue(task.units().stream().anyMatch(u -> u.plan().sweep() == 1), task.toString());
            assertEquals(IntervalSet.range(1, 65), task.closedSets().get("all"));
        }
    }

    @Test
    void aSmallBacklogStaysWithTheSlots() {
        snapshotDone();
        parts(2, 64);
        assertEquals(List.of(), rounds(handedOut(4)));
        assertEquals(Optional.empty(), parts.planStatus().reason());
    }

    @Test
    void aRoundWithNothingCommittedIsHandedOutAgain() {
        snapshotDone();
        parts(2, 65);
        List<Plan> first = rounds(handedOut(4));
        now += 60_000;
        assertEquals(first, rounds(handedOut(2)));
    }

    @Test
    void theNextRoundWaitsForTheMinInterval() {
        snapshotDone();
        parts(2, 65);
        handedOut(4);
        parts(66, 129);
        now += 29_999;
        assertEquals(1, rounds(handedOut(4)).size());
        now += 1;
        List<Plan> rounds = rounds(handedOut(4));
        assertEquals(2, rounds.size());
        assertEquals(IntervalSet.range(66, 129), rounds.get(1).closedSet());
        assertEquals(2, rounds.get(1).sweep());
    }

    // the race: the old generation's slots kept delivering until they were fenced. Nothing of the
    // round is committed, so its blocks go back to their slots rather than keep tiles cut for more
    @Test
    void aRoundTheSlotsDeliveredIntoGoesBackToTheSlotsWhole() {
        snapshotDone();
        parts(2, 65);
        rounds(handedOut(4));
        slotDelivered(5);
        slotDelivered(6);
        assertTrue(parts.reconfigurationReason().orElseThrow().contains("5-6"));
        List<TaskAssignment> tasks = assignments(4);
        assertEquals(List.of(), rounds(handedOut(4)));
        for (TaskAssignment task : tasks) {
            assertEquals(IntervalSet.of(1), task.closedSets().get("all"), task.toString());
        }
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    // G-E review: two 1-row blocks left in two tiles could never carry the round's plan entry,
    // sweep entry and unit (three records), so the round would wait in every generation
    @Test
    void aRoundTheSlotsDeliveredAllButTwoBlocksOfLeavesThemToTheSlots() {
        snapshotDone();
        parts(2, 65);
        rounds(handedOut(4));
        for (long b = 2; b <= 65; b++) {
            if (b != 10 && b != 50) {
                slotDelivered(b);
            }
        }
        List<TaskAssignment> tasks = assignments(4);
        assertEquals(List.of(), rounds(handedOut(4)));
        for (TaskAssignment task : tasks) {
            assertTrue(task.units().stream().noneMatch(u -> Plan.isRound(u.plan().sweep())));
            assertEquals(IntervalSet.of(1), task.closedSets().get("all"), task.toString());
        }
    }

    // what the slots left is a backlog again: a round cut from it has tiles of its own blocks
    @Test
    void aRoundTheSlotsDeliveredIntoIsCutAgainFromTheBacklogOnceDue() {
        snapshotDone();
        parts(2, 129);
        Plan first = rounds(handedOut(4)).get(0);
        slotDelivered(5);
        slotDelivered(6);
        now += 30_000;
        List<Plan> again = rounds(handedOut(4));
        assertEquals(1, again.size());
        assertEquals(1, again.get(0).sweep());
        assertEquals(IntervalSet.parse("2-4,7-129"), again.get(0).closedSet());
        assertFalse(again.get(0).units().equals(first.units()), "tiles of its own blocks");
    }

    @Test
    void aRoundTheSlotsDeliveredWhollyIsDropped() {
        snapshotDone();
        parts(2, 65);
        rounds(handedOut(4));
        for (long b = 2; b <= 65; b++) {
            slotDelivered(b);
        }
        assertEquals(List.of(), rounds(handedOut(4)));
    }

    @Test
    void aCommittedRoundTheSlotsDeliveredIntoStops() {
        snapshotDone();
        parts(2, 65);
        commitUnit(rounds(handedOut(4)).get(0), 0);
        slotDelivered(5);
        assertThrows(IdentityConflictException.class, () -> handedOut(4));
    }

    // a restart forgets what was handed out; the offsets keep what was committed
    @Test
    void aCommittedRoundIsAdoptedAfterARestartWithoutItsDoneUnits() {
        snapshotDone();
        parts(2, 65);
        Plan round = rounds(handedOut(4)).get(0);
        commitUnit(round, 0);
        parts = connector(props);
        List<TaskAssignment> tasks = assignments(4);
        assertEquals(List.of(round), rounds(handedOut(4)));
        for (TaskAssignment task : tasks) {
            assertFalse(task.units().contains(new UnitRef(round, 0)), task.toString());
            assertEquals(Map.of("all", List.of(1)), task.rounds());
        }
    }

    private Plan committedRound(int sweep, long block) {
        part(block);
        Plan round =
                Plan.of(
                        "all",
                        sweep,
                        0,
                        IntervalSet.of(block),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        commitUnit(round, 0);
        return round;
    }

    // a finished round is held by no task, but every task knows its number and closed set
    @Test
    void aRoundIsNumberedAboveTheCommittedOnes() {
        snapshotDone();
        committedRound(6, 500);
        parts(2, 65);
        List<TaskAssignment> tasks = assignments(4);
        for (TaskAssignment task : tasks) {
            assertEquals(Map.of("all", List.of(6, 7)), task.rounds());
            assertEquals(IntervalSet.parse("1-65,500"), task.closedSets().get("all"));
        }
        List<Plan> rounds = rounds(handedOut(4));
        assertEquals(List.of(7), rounds.stream().map(Plan::sweep).collect(Collectors.toList()));
        assertEquals(IntervalSet.range(2, 65), rounds.get(0).closedSet());
    }

    // I-18: the count lives in the offsets, so a restart doesn't reset it
    @Test
    void after63RoundsTheSlotsReadEveryBacklog() {
        snapshotDone();
        committedRound(Plan.LAST_ROUND, 500);
        parts(2, 65);
        parts = connector(props);
        assertEquals(List.of(), rounds(handedOut(4)));
        assertEquals(Map.of("all", List.of(Plan.LAST_ROUND)), assignments(4).get(0).rounds());
        assertEquals(Optional.empty(), parts.planStatus().reason());
    }

    @Test
    void theRunningCheckAsksForARoundWhenOneIsDueAndNotAgainSoon() {
        snapshotDone();
        assertEquals(Optional.empty(), parts.planStatus().reason());
        parts(2, 65);
        assertTrue(parts.planStatus().reason().orElseThrow().contains("catch-up round 1"));
        now += 5_000;
        assertEquals(Optional.empty(), parts.planStatus().reason());
        assertEquals(1, rounds(handedOut(4)).size());
        parts(66, 129);
        now += 30_000;
        assertTrue(parts.planStatus().reason().orElseThrow().contains("catch-up round 2"));
    }

    // the start set belongs to nobody; before it is committed nothing is sent, so no round either
    @Test
    void anIncrementalRoundWaitsForTheStartSetAndLeavesItOut() {
        Map<String, String> incremental = props("incremental");
        parts = connector(incremental);
        parts(1, 74);
        assertEquals(
                List.of(),
                rounds(
                        parts.taskConfigs(incremental, 2).stream()
                                .map(TaskConfigs::decode)
                                .flatMap(t -> t.heldPlans().stream())
                                .collect(Collectors.toList())));
        offsets.commit(
                OffsetKeys.start(TABLE),
                OffsetCodec.encode(StartSet.of(Map.of("all", IntervalSet.range(1, 10)))));
        List<Plan> rounds =
                rounds(
                        parts.taskConfigs(incremental, 2).stream()
                                .map(TaskConfigs::decode)
                                .flatMap(t -> t.heldPlans().stream())
                                .distinct()
                                .collect(Collectors.toList()));
        assertEquals(1, rounds.size());
        assertEquals(IntervalSet.range(11, 74), rounds.get(0).closedSet());
    }

    @Test
    void theSnapshotModePlansNoRound() {
        Map<String, String> snapshot = props("snapshot");
        parts = connector(snapshot);
        parts(1, 100);
        List<Plan> plans =
                parts.taskConfigs(snapshot, 2).stream()
                        .map(TaskConfigs::decode)
                        .flatMap(t -> t.heldPlans().stream())
                        .collect(Collectors.toList());
        assertEquals(List.of(), rounds(plans));
        assertEquals(Optional.empty(), parts.planStatus().reason());
    }

    // a round handed out again is the plan as handed out, or none: an uncommitted plan whose
    // blocks shrank keeps no tiles cut for blocks it no longer holds
    @Test
    void aRoundIsHandedOutAgainOnlyWhole() {
        Plan round =
                Plan.of(
                        "all",
                        1,
                        0,
                        IntervalSet.range(1, 3_000),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        assertEquals(Optional.of(round), CatchUpPlanning.untouched(round, IntervalSet.empty()));
        assertEquals(Optional.empty(), CatchUpPlanning.untouched(round, IntervalSet.range(1, 10)));
    }
}
