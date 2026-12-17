package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** A block number given out again after its part was lost stops the task (plain MergeTree). */
class BlockReuseRuleTest {

    private static final String P = "202611";

    private final FakeMetadata metadata = new FakeMetadata();
    private final List<Part> active = new ArrayList<>();
    private final List<SlotProgress> slots = new ArrayList<>();
    private final List<Plan> plans = new ArrayList<>();

    private Set<String> orphaned = Set.of();
    private Set<String> beforeRestart = Set.of();
    private List<PartEvent> events = List.of();
    private long uptime = 1_000_000;

    private Optional<Violation> check() {
        return new BlockReuseRule()
                .check(
                        Cycles.of(metadata)
                                .blocks(active, slots, plans)
                                .partEvents(events)
                                .reuseHistory(orphaned, beforeRestart, uptime)
                                .build());
    }

    private static Part fresh(long block, String hash) {
        return new Part(P + "_" + block + "_" + block + "_0", P, block, block, 0, 1, hash);
    }

    // slot 5 read block 5 from its part as inserted
    private SlotProgress delivered(Part read) {
        return SlotProgress.empty(P, Slots.slotOf(read.minBlock()))
                .withBlock(read.minBlock(), IntervalSet.empty())
                .withFingerprint(read, List.of(read));
    }

    private static Plan plan(IntervalSet closedSet, Map<String, String> fingerprints) {
        return Plan.of(
                P,
                0,
                0,
                closedSet,
                List.of(List.of("id", "UInt64")),
                List.of(PlanUnit.tile(0, KeyRange.all(), 10)),
                fingerprints);
    }

    private Violation reuse() {
        Violation violation = check().orElseThrow();
        assertEquals("runtime.block-reuse", violation.ruleId());
        assertEquals(ReasonCode.REUSE, violation.reason());
        return violation;
    }

    @Test
    void theDeliveredPartUnchangedPasses() {
        Part read = fresh(5, "h5");
        active.add(read);
        slots.add(delivered(read));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aDeliveredBlockWhosePartChangedStops() {
        slots.add(delivered(fresh(5, "h5")));
        active.add(fresh(5, "other"));
        String message = reuse().message();
        assertTrue(message.contains("block 5") && message.contains("h5"), message);
    }

    @Test
    void aNewPartAtABlockDeliveredFromAMergeStops() {
        SlotProgress merged = SlotProgress.empty(P, 5).withBlock(5, IntervalSet.empty());
        slots.add(merged);
        active.add(fresh(5, "new"));
        assertTrue(reuse().message().contains(P + "_5_5_0"));
    }

    @Test
    void undeliveredAndMutatedPartsAreNotChecked() {
        slots.add(SlotProgress.empty(P, 5));
        active.add(fresh(5, "h5"));
        assertEquals(Optional.empty(), check(), "not delivered yet");
        slots.set(0, SlotProgress.empty(P, 5).withBlock(5, IntervalSet.empty()));
        active.set(0, new Part(P + "_5_5_0_7", P, 5, 5, 0, 1, "mutated"));
        assertEquals(Optional.empty(), check(), "a mutation changes the hash");
    }

    @Test
    void blocksBelowACappedFingerprintListAreNotChecked() {
        SlotProgress slot5 = SlotProgress.empty(P, 5);
        List<Part> reads = new ArrayList<>();
        for (long q = 0; q <= SlotProgress.MAX_FINGERPRINTS; q++) {
            Part read = fresh(Slots.blockAt(5, q), "h" + q);
            reads.add(read);
            slot5 =
                    slot5.withBlock(read.minBlock(), IntervalSet.empty())
                            .withFingerprint(read, reads);
        }
        slots.add(slot5);
        active.addAll(reads);
        assertEquals(Optional.empty(), check(), "block 5's fingerprint went to keep the cap");
        active.set(1, fresh(Slots.blockAt(5, 1), "other"));
        assertTrue(check().isPresent(), "the newest blocks are still checked");
    }

    @Test
    void aClosedSetPartWithANewHashStops() {
        plans.add(plan(IntervalSet.range(1, 3), Map.of(P + "_2_2_0", "h2", P + "_1_1_0", "h1")));
        active.add(fresh(1, "h1"));
        active.add(fresh(2, "other"));
        assertTrue(reuse().message().contains("snapshot"));
    }

    @Test
    void aPartAsInsertedInAClosedSetThatThePlanDidNotSeeStops() {
        plans.add(plan(IntervalSet.range(1, 3), Map.of(P + "_1_3_1", "m")));
        active.add(fresh(2, "new"));
        reuse();
    }

    @Test
    void replicatedTablesAreNotChecked() {
        metadata.recreate("ReplicatedMergeTree", FakeMetadata.UUID);
        slots.add(delivered(fresh(5, "h5")));
        active.add(fresh(5, "other"));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aMergeOfTheReadPartIsNotAReuse() {
        slots.add(delivered(fresh(5, "h5")));
        active.add(new Part(P + "_1_9_1", P, 1, 9, 1, 9, "m"));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void aBlockWhosePartWentAndThatAMergeHoldsAgainStops() {
        // the read part was lost, the number given out again, and the new part merged at once
        slots.add(delivered(fresh(5, "h5")));
        orphaned = Set.of(P + "_5_5_0");
        active.add(new Part(P + "_1_9_1", P, 1, 9, 1, 9, "m"));
        assertTrue(reuse().message().contains("was gone"));
    }

    @Test
    void aPartReadBeforeARestartThatAnInsertCreatesAgainStops() {
        slots.add(delivered(fresh(5, "h5")));
        beforeRestart = Set.of(P + "_5_5_0");
        uptime = 30;
        events = List.of(new PartEvent(P + "_5_5_0", PartEvent.Type.NEW_PART, 1, 12));
        active.add(new Part(P + "_1_9_1", P, 1, 9, 1, 9, "m"));
        assertTrue(reuse().message().contains("restart"));
    }

    @Test
    void theInsertThatCreatedAPartBeforeTheRestartIsNotAReuse() {
        Part read = fresh(5, "h5");
        slots.add(delivered(read));
        active.add(read);
        beforeRestart = Set.of(P + "_5_5_0");
        uptime = 30;
        events = List.of(new PartEvent(P + "_5_5_0", PartEvent.Type.NEW_PART, 1, 45));
        assertEquals(Optional.empty(), check());
    }

    // the cap leaves out old delivered blocks only: a block being sliced is checked however old
    @Test
    void aBlockBeingSlicedBelowACappedListIsStillChecked() {
        Part sliced = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty(P, 5)
                        .withSlicing(5, "sh", IntervalSet.empty())
                        .withFingerprint(sliced, List.of(sliced));
        List<Part> reads = new ArrayList<>(List.of(sliced));
        for (long q = 1; q <= SlotProgress.MAX_FINGERPRINTS + 1; q++) {
            Part read = fresh(Slots.blockAt(5, q), "h" + q);
            reads.add(read);
            slot5 =
                    slot5.withBlock(read.minBlock(), IntervalSet.empty())
                            .withFingerprint(read, reads);
        }
        slots.add(slot5);
        active.addAll(reads);
        assertEquals(Optional.empty(), check());
        active.set(0, fresh(5, "other"));
        assertTrue(reuse().message().contains("block 5 "), "the new insert at the sliced block");
    }

    @Test
    void aBlockBeingSlicedWithoutAFingerprintBelowACappedListStops() {
        Map<String, String> fingerprints = new java.util.HashMap<>();
        for (long q = 1; q <= SlotProgress.MAX_FINGERPRINTS; q++) {
            fingerprints.put(fresh(Slots.blockAt(5, q), "").name(), "h" + q);
        }
        slots.add(
                SlotProgress.of(
                        P,
                        5,
                        IntervalSet.range(1, SlotProgress.MAX_FINGERPRINTS),
                        fingerprints,
                        Map.of(5L, "sh")));
        active.add(fresh(5, "h5"));
        assertTrue(reuse().message().contains("another part"));
    }
}
