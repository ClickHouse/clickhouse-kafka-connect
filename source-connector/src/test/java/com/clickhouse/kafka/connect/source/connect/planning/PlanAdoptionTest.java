package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

class PlanAdoptionTest {

    private static final String TABLE = "shop.orders";

    private static Plan plan(int index, KeyRange... ranges) {
        List<PlanUnit> units = new java.util.ArrayList<>();
        for (KeyRange range : ranges) {
            units.add(PlanUnit.tile(units.size(), range, 100));
        }
        return Plan.of(
                "202610",
                0,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "UInt64")),
                units,
                Map.of());
    }

    private static KeyRange range(String lo, String hi) {
        return KeyRange.between(
                lo == null ? List.of() : List.of(lo), false, hi == null ? List.of() : List.of(hi));
    }

    private final FakeOffsets offsets = new FakeOffsets();
    private final List<Long> pauses = new java.util.ArrayList<>();
    private Runnable duringPause = () -> {};
    private final PlanAdoption adoption =
            new PlanAdoption(
                    TABLE,
                    offsets,
                    ms -> {
                        pauses.add(ms);
                        duringPause.run();
                    });

    private void commitSweepEntry(Plan... plans) {
        List<StoredPlan> stored = new java.util.ArrayList<>();
        for (Plan plan : plans) {
            stored.add(StoredPlan.of(plan));
        }
        offsets.commit(OffsetKeys.sweep(TABLE, "202610", 0), OffsetCodec.encodeSweep(stored));
    }

    private void commitPlanEntry(Plan plan) {
        StoredPlan stored = StoredPlan.of(plan);
        offsets.commit(
                OffsetKeys.plan(TABLE, plan.partition(), plan.sweep(), plan.index(), stored.hash()),
                OffsetCodec.encode(stored));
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

    @Test
    void nothingCommittedMeansNothingToAdopt() {
        assertEquals(Optional.empty(), adoption.committed("202610", 0));
    }

    @Test
    void committedPlanIsAdoptedNotReplanned() {
        Plan committed = plan(0, range(null, "5"), range("5", null));
        commitUnit(committed, 1);
        assertEquals(Optional.of(List.of(committed)), adoption.committed("202610", 0));
    }

    @Test
    void aPlanCarriedInlineIsAdoptedToo() {
        Plan committed = plan(0, range(null, null));
        StoredPlan stored = StoredPlan.of(committed);
        offsets.commit(
                OffsetKeys.unit(TABLE, "202610", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 1), stored));
        assertEquals(Optional.of(List.of(committed)), adoption.committed("202610", 0));
    }

    // the first unit of the sweep carried both plans; plan 1 has no unit committed yet
    @Test
    void aPartlyCommittedSweepIsAdoptedWholeFromItsSweepEntry() {
        Plan first = plan(0, range(null, "5"), range("5", "9"));
        Plan second = plan(1, range("9", null));
        commitUnit(first, 0);
        commitPlanEntry(second);
        commitSweepEntry(first, second);
        assertEquals(Optional.of(List.of(first, second)), adoption.committed("202610", 0));
    }

    @Test
    void aSweepEntryWhosePlansArentAllVisibleIsUnsettled() {
        Plan first = plan(0, range(null, "9"));
        Plan second = plan(1, range("9", null));
        commitUnit(first, 0);
        commitSweepEntry(first, second);
        assertTrue(adoption.read("202610", 0).isUnsettled());
    }

    // a torn read: the transaction's sweep entry and plan entries sit in different partitions
    @Test
    void anUnsettledSweepIsReadAgainBeforeItIsAdopted() {
        Plan first = plan(0, range(null, "9"));
        Plan second = plan(1, range("9", null));
        commitUnit(first, 0);
        commitSweepEntry(first, second);
        duringPause = () -> commitPlanEntry(second);
        assertEquals(Optional.of(List.of(first, second)), adoption.committed("202610", 0));
        assertEquals(1, pauses.size());
    }

    @Test
    void aUnitWhosePlanEntryIsntVisibleIsUnsettled() {
        Plan committed = plan(0, range(null, null));
        offsets.commit(
                OffsetKeys.unit(TABLE, "202610", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(committed).hash(), 100)));
        assertTrue(adoption.read("202610", 0).isUnsettled());
    }

    // offsets no writer of this version leaves: plans with units but no sweep entry naming them
    @Test
    void unitsOfSeveralPlansWithoutASweepEntryStopAfterReadingThemAgain() {
        Plan first = plan(0, range(null, "9"));
        Plan third = plan(2, range("20", null));
        commitUnit(first, 0);
        commitUnit(third, 0);
        assertThrows(IdentityConflictException.class, () -> adoption.committed("202610", 0));
        assertEquals(2, pauses.size(), "three reads");
    }

    @Test
    void aLaterPlanCommittedWithoutTheFirstOrASweepEntryStops() {
        commitUnit(plan(1, range("9", null)), 0);
        assertThrows(IdentityConflictException.class, () -> adoption.committed("202610", 0));
    }

    // the connector's check runs every few seconds: a sweep's later plans can only commit after
    // its sweep entry, so it reads that and plan 0's units
    @Test
    void theRunningCheckReadsOnlyTheSweepEntryAndTheFirstPlan() {
        commitUnit(plan(2, range("20", null)), 0);
        assertTrue(adoption.read("202610", 0).isUnsettled());
        assertEquals(Optional.empty(), adoption.readForCheck("202610", 0).plans());
        assertTrue(!adoption.readForCheck("202610", 0).isUnsettled());
        Plan first = plan(0, range(null, null));
        commitUnit(first, 7);
        assertEquals(Optional.of(List.of(first)), adoption.readForCheck("202610", 0).plans());
    }

    @Test
    void twoCommittedPlansForOneSweepStop() {
        commitUnit(plan(0, range(null, null)), 0);
        commitUnit(plan(0, range(null, "5"), range("5", null)), 1);
        assertThrows(IdentityConflictException.class, () -> adoption.read("202610", 0));
    }

    private static Plan nullableKeyPlan(int index, PlanUnit... units) {
        return Plan.of(
                "202610",
                0,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "Nullable(Float64)")),
                List.of(units),
                Map.of());
    }

    // a nullable float key's edge units spilled alone into plan 1; a read before its sweep entry
    // is visible must not adopt plan 0 alone
    @Test
    void aPlanWithoutTheEdgeUnitsItsKeyNeedsIsUnsettled() {
        Plan first =
                nullableKeyPlan(
                        0,
                        PlanUnit.tile(0, range(null, "5"), 100),
                        PlanUnit.tile(1, range("5", null), 100));
        Plan second =
                nullableKeyPlan(
                        1,
                        PlanUnit.tile(0, KeyRange.all(), "isNull(id)", 10),
                        PlanUnit.tile(1, KeyRange.all(), "isNaN(id)", 10));
        commitUnit(first, 0);
        assertTrue(adoption.readForCheck("202610", 0).isUnsettled());
        assertTrue(adoption.read("202610", 0).isUnsettled());
        commitPlanEntry(second);
        commitSweepEntry(first, second);
        assertEquals(Optional.of(List.of(first, second)), adoption.committed("202610", 0));
    }

    @Test
    void aPlanWithItsEdgeUnitsIsAdoptedAlone() {
        Plan whole =
                nullableKeyPlan(
                        0,
                        PlanUnit.tile(0, range(null, null), 100),
                        PlanUnit.tile(1, KeyRange.all(), "isNull(id)", 10),
                        PlanUnit.tile(2, KeyRange.all(), "isNaN(id)", 10));
        commitUnit(whole, 0);
        assertEquals(Optional.of(List.of(whole)), adoption.committed("202610", 0));
    }

    // an interrupt while waiting for a torn read to settle is no proof of edited offsets
    @Test
    void anInterruptWhileItSettlesIsNoIdentityConflict() {
        Plan first = plan(0, range(null, "9"));
        Plan second = plan(1, range("9", null));
        commitUnit(first, 0);
        commitSweepEntry(first, second);
        PlanAdoption interrupted =
                new PlanAdoption(
                        TABLE,
                        offsets,
                        ms -> {
                            throw new InterruptedException();
                        });
        try {
            ConnectException e =
                    assertThrows(ConnectException.class, () -> interrupted.committed("202610", 0));
            assertFalse(e instanceof IdentityConflictException, e.toString());
            assertTrue(e.getMessage().contains("interrupted"), e.getMessage());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void aRoundIsProbedAsOnePlanOf256UnitKeys() {
        adoption.read("202610", 1);
        assertTrue(offsets.keysAsked <= 1 + Plan.unitsToProbe(1), offsets.keysAsked + " keys");
    }

    @Test
    void aTaskProbesEachRoundAsOnePlanOf256UnitKeys() {
        Plan round =
                Plan.of(
                        "202610",
                        7,
                        0,
                        IntervalSet.parse("1-9"),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 100)),
                        Map.of());
        TaskAssignment task =
                TaskAssigner.assign(List.of(round), 1, false, p -> StoredPlan.of(p).hash()).get(0);
        OffsetStore.read(offsets, TABLE, task);
        assertTrue(offsets.keysAsked <= 2 + Plan.unitsToProbe(7), offsets.keysAsked + " keys");
    }
}
