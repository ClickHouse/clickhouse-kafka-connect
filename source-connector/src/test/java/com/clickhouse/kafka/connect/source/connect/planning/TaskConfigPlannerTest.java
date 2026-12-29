package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The connector's plans across reconfigurations, and its check while running. */
class TaskConfigPlannerTest {

    private static final String TABLE = "shop.orders";

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();
    private final Map<String, String> props = props();
    private final TaskConfigPlanner parts =
            new TaskConfigPlanner(
                    new SourceConfig(props),
                    metadata,
                    offsets,
                    Validators.builtIn(),
                    System::currentTimeMillis);

    private static Map<String, String> props() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("max.rows.per.transaction", "1000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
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

    private List<Plan> handedOut(int tasks) {
        List<Plan> plans = new ArrayList<>();
        for (Map<String, String> config : parts.taskConfigs(props, tasks)) {
            for (Plan plan : TaskConfigs.decode(config).heldPlans()) {
                if (!plans.contains(plan)) {
                    plans.add(plan);
                }
            }
        }
        return plans;
    }

    private void commitUnit(Plan plan, int unit) {
        StoredPlan stored = StoredPlan.of(plan);
        offsets.commit(
                OffsetKeys.plan(TABLE, plan.partition(), plan.sweep(), plan.index(), stored.hash()),
                OffsetCodec.encode(stored));
        offsets.commit(
                OffsetKeys.unit(TABLE, plan.partition(), plan.sweep(), plan.index(), unit),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 100)));
    }

    private void slotDelivered(long block) {
        int slot = Slots.slotOf(block);
        SlotProgress progress =
                OffsetStore.slot(offsets, TABLE, "all", slot).withBlock(block, IntervalSet.empty());
        offsets.commit(OffsetKeys.slot(TABLE, "all", slot), OffsetCodec.encode(progress));
    }

    // the old generation committed its own plan after the connector read the offsets
    @Test
    void connectorAdoptsTheCommittedPlan() {
        part(1);
        List<Plan> mine = handedOut(1);
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        Plan old =
                Plan.of(
                        "all",
                        0,
                        0,
                        IntervalSet.of(1),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        assertNotEquals(List.of(old), mine);
        commitUnit(old, 0);
        assertTrue(parts.reconfigurationReason().isPresent());
        assertEquals(List.of(old), handedOut(1));
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void aClosedSetTheSlotsDeliveredIntoAsksForAReplan() {
        part(1);
        part(2);
        assertEquals(IntervalSet.parse("1-2"), handedOut(2).get(0).closedSet());
        slotDelivered(2);
        assertTrue(parts.reconfigurationReason().orElseThrow().contains("2"));
        assertEquals(IntervalSet.of(1), handedOut(2).get(0).closedSet());
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void plansCommittedAsHandedOutSettleAndAreNotReadAgain() {
        part(1);
        commitUnit(handedOut(1).get(0), 0);
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        int reads = offsets.reads;
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        assertEquals(reads, offsets.reads);
    }

    // a reconfiguration for another reason must not re-plan what the old generation may commit
    @Test
    void aPlanWithNothingCommittedIsHandedOutAgain() {
        part(1);
        List<Plan> first = handedOut(1);
        part(3);
        assertEquals(first, handedOut(4));
    }

    private void commitSnapshotOfAnotherPartition() {
        metadata.parts.add(new Part("202611_5_5_0", "202611", 5, 5, 0, 1_000, "h"));
        commitUnit(
                Plan.of(
                        "202611",
                        0,
                        0,
                        IntervalSet.of(5),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of()),
                0);
    }

    // a slot task holds back when an active partition its config lacks has a committed sweep;
    // the check finds it too, or that task waits for the next rebalance
    @Test
    void aCommittedSweepOfAPartitionTheConfigsLackAsksForAReplan() {
        part(1);
        handedOut(1);
        commitSnapshotOfAnotherPartition();
        assertTrue(parts.reconfigurationReason().orElseThrow().contains("202611"));
        assertTrue(handedOut(1).stream().anyMatch(p -> p.partition().equals("202611")));
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void aPartitionTheConfigsLackWithNothingCommittedIsNoReason() {
        part(1);
        handedOut(1);
        metadata.parts.add(new Part("202611_5_5_0", "202611", 5, 5, 0, 1_000, "h"));
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void theActivePartsAreReadOncePerSeveralChecks() {
        part(1);
        handedOut(1);
        int before = metadata.activePartsReads;
        for (int i = 0; i < PlanCheck.ACTIVE_PARTS_EVERY_CHECKS; i++) {
            parts.reconfigurationReason();
        }
        assertEquals(before + 1, metadata.activePartsReads);
    }

    // without tiles and slots together no task checks for an unknown snapshot, only for rounds
    @Test
    void theIncrementalCheckLooksForUnknownRoundsButNoSnapshot() {
        Map<String, String> incremental = new HashMap<>(props);
        incremental.put("mode", "incremental");
        TaskConfigPlanner parts =
                new TaskConfigPlanner(
                        new SourceConfig(incremental),
                        metadata,
                        offsets,
                        Validators.builtIn(),
                        System::currentTimeMillis);
        part(1);
        parts.taskConfigs(incremental, 1);
        commitSnapshotOfAnotherPartition();
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        Plan round =
                Plan.of(
                        "all",
                        4,
                        0,
                        IntervalSet.of(1),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        StoredPlan stored = StoredPlan.of(round);
        offsets.commit(OffsetKeys.sweep(TABLE, "all", 4), OffsetCodec.encodeSweep(List.of(stored)));
        for (int i = 1; i < PlanCheck.ACTIVE_PARTS_EVERY_CHECKS; i++) {
            parts.reconfigurationReason();
        }
        assertTrue(
                parts.reconfigurationReason().orElseThrow().contains("all=[4]"),
                "a round committed after the connector read the offsets");
    }

    @Test
    void theSnapshotModeCheckNeverReadsTheActiveParts() {
        Map<String, String> snapshot = new HashMap<>(props);
        snapshot.put("mode", "snapshot");
        TaskConfigPlanner parts =
                new TaskConfigPlanner(
                        new SourceConfig(snapshot),
                        metadata,
                        offsets,
                        Validators.builtIn(),
                        System::currentTimeMillis);
        part(1);
        parts.taskConfigs(snapshot, 1);
        int before = metadata.activePartsReads;
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        assertEquals(before, metadata.activePartsReads);
    }

    @Test
    void theStatusNamesTheGenerationItChecked() {
        part(1);
        assertEquals(0, parts.planStatus().generation());
        handedOut(1);
        handedOut(2);
        assertEquals(2, parts.planStatus().generation());
    }

    // a sweep whose tiles all read no rows never commits; it mustn't be probed every interval
    @Test
    void aSweepWithNothingCommittedIsProbedLessAndLessOften() {
        part(1);
        Plan mine = handedOut(1).get(0);
        int reads = offsets.reads;
        int checks = 4 * PlanCheck.MAX_PROBE_GAP_CHECKS;
        for (int i = 0; i < checks; i++) {
            assertEquals(Optional.empty(), parts.reconfigurationReason());
        }
        int perProbe = 3; // the sweep entry, plan 0's units, the slots
        assertTrue(offsets.reads - reads <= perProbe * 9, offsets.reads - reads + " reads");
        Plan old =
                Plan.of(
                        "all",
                        0,
                        0,
                        mine.closedSet(),
                        mine.keyColumns(),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        commitUnit(old, 0);
        boolean found = false;
        for (int i = 0; i < PlanCheck.MAX_PROBE_GAP_CHECKS && !found; i++) {
            found = parts.reconfigurationReason().isPresent();
        }
        assertTrue(found, "a stale plan is still found within the longest gap");
    }

    // 8 partitions of 2,000 tiles each
    private void largePartitions() {
        for (int p = 0; p < 8; p++) {
            String partition = "20260" + p;
            String name = partition + "_1_1_0";
            metadata.parts.add(new Part(name, partition, 1, 1, 0, 2_000_000, "h" + name));
            for (long k = 0; k < 2_000; k++) {
                metadata.marks.add(
                        new Mark(
                                name,
                                1_000,
                                Optional.of(List.of(Long.toString(1_000_000_000L + 1_000 * k)))));
            }
        }
    }

    // a single task would hold every plan of the table in its config
    @Test
    void aTaskConfigOverTheConfigTopicLimitIsRefused() {
        largePartitions();
        IneligibleTableException e =
                assertThrows(IneligibleTableException.class, () -> parts.taskConfigs(props, 1));
        assertEquals(ReasonCode.SETTINGS, e.reason());
        assertTrue(e.getMessage().contains("max.rows.per.transaction"), e.getMessage());
        assertTrue(e.getMessage().contains("tasks.max"), e.getMessage());
    }

    @Test
    void moreTasksKeepEachConfigUnderTheLimit() {
        largePartitions();
        for (Map<String, String> config : parts.taskConfigs(props, 8)) {
            long bytes = TaskConfigs.recordBytes(config);
            assertTrue(bytes <= TaskConfigs.MAX_RECORD_BYTES, bytes + " bytes");
        }
    }
}
