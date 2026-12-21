package com.clickhouse.kafka.connect.source.task.unit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.task.unit.slot.FakeSliceSources;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBook;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotPolicies;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotSources;
import com.clickhouse.kafka.connect.source.task.unit.tile.TilePolicies;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/** How the policies hand out units when several are read at once. */
class ParallelPicksTest {

    private static Plan plan(int sweep, int index, int units, long rowsEach) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(
                    PlanUnit.tile(
                            i,
                            KeyRange.between(List.of(index + "" + i), false, List.of()),
                            rowsEach));
        }
        return Plan.of(
                "all",
                sweep,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    private static List<UnitRef> refs(Plan... plans) {
        List<UnitRef> refs = new ArrayList<>();
        for (Plan plan : plans) {
            for (int unit = 0; unit < plan.units().size(); unit++) {
                refs.add(new UnitRef(plan, unit));
            }
        }
        return refs;
    }

    private static UnitPolicy snapshot(Predicate<Plan> awaitsCarrier, Plan... plans) {
        return UnitPolicies.of(TilePolicies.forTask(refs(plans), List::of, awaitsCarrier))
                .of(UnitKind.SNAPSHOT_TILE);
    }

    private static List<WorkItem> drain(UnitPolicy policy) {
        List<WorkItem> items = new ArrayList<>();
        for (Optional<WorkItem> next = policy.next(); next.isPresent(); next = policy.next()) {
            items.add(next.get());
        }
        return items;
    }

    @Test
    void eachTileIsHandedOutOnceInAssignedOrder() {
        Plan plan = plan(0, 0, 3, 10);
        UnitPolicy tiles = snapshot(p -> false, plan);
        List<WorkItem> out = drain(tiles);
        assertEquals(3, out.size());
        assertEquals(List.of("all/0/0/0", "all/0/0/1", "all/0/0/2"), ids(out));
    }

    private static List<String> ids(List<WorkItem> items) {
        List<String> ids = new ArrayList<>();
        items.forEach(i -> ids.add(i.id()));
        return ids;
    }

    @Test
    void aReleasedTileIsHandedOutAgainInItsPlace() {
        UnitPolicy tiles = snapshot(p -> false, plan(0, 0, 3, 10));
        List<WorkItem> out = drain(tiles);
        tiles.release(out.get(1));
        tiles.release(out.get(0));
        assertEquals(List.of(out.get(0), out.get(1)), drain(tiles));
    }

    @Test
    void tilesCompleteInTheOrderTheirReadsAreReturned() {
        UnitPolicy tiles = snapshot(p -> false, plan(0, 0, 3, 10));
        List<WorkItem> out = drain(tiles);
        tiles.completed(out.get(1));
        tiles.completed(out.get(0));
        tiles.release(out.get(2));
        assertEquals(List.of(out.get(2)), drain(tiles));
        assertThrows(IllegalStateException.class, () -> tiles.completed(out.get(0)));
    }

    @Test
    void anAbandonedTileIsHandedOutAgain() {
        UnitPolicy tiles = snapshot(p -> false, plan(0, 0, 1, 10));
        WorkItem tile = tiles.next().orElseThrow();
        tiles.abandon(tile);
        assertEquals(List.of(tile), drain(tiles));
    }

    @Test
    void aPostponedTileGoesBehindTheOthersStillPending() {
        UnitPolicy tiles = snapshot(p -> false, plan(0, 0, 3, 10));
        WorkItem first = tiles.next().orElseThrow();
        tiles.postpone(first);
        assertEquals(List.of("all/0/0/1", "all/0/0/2", "all/0/0/0"), ids(drain(tiles)));
    }

    // R25: the first tile committed of such a sweep carries its entries; the others wait for it
    @Test
    void aSweepAwaitingItsCarrierHasOneTileOutAtATime() {
        Plan first = plan(0, 0, 2, 10);
        Plan second = plan(0, 1, 2, 10);
        Plan round = plan(1, 0, 2, 10);
        Set<Integer> carried = new java.util.HashSet<>();
        UnitPolicy tiles =
                snapshot(p -> p.sweep() == 0 && !carried.contains(p.sweep()), first, second);
        List<WorkItem> out = drain(tiles);
        assertEquals(List.of("all/0/0/0"), ids(out), "one tile of the sweep");
        tiles.completed(out.get(0));
        carried.add(0);
        assertEquals(3, drain(tiles).size(), "then the rest at once");
        UnitPolicy rounds =
                UnitPolicies.of(TilePolicies.forTask(refs(round), List::of, p -> true))
                        .of(UnitKind.CATCH_UP_TILE);
        assertEquals(1, drain(rounds).size());
    }

    @Test
    void aTileReportsItsEstimatedRows() {
        UnitPolicy tiles = snapshot(p -> false, plan(0, 0, 1, 250_000));
        assertEquals(250_000, tiles.expectedRows(tiles.next().orElseThrow()));
    }

    // a slot's blocks, as positions 0, 1, 2…: blocks 40 and 55 are both in slot 10
    private static final int SLOT = Slots.slotOf(40);

    private static Part fresh(long block) {
        return new Part(
                "all_" + block + "_" + block + "_0", "all", block, block, 0, 10, "h" + block);
    }

    private final List<Part> parts = new ArrayList<>();
    private long now;
    private final SlotBook book =
            new SlotBook(
                    (partition, slot) ->
                            SlotProgress.of(partition, slot, IntervalSet.empty(), Map.of()));

    private UnitPolicies slots(long maxRows) {
        List<UnitPolicy> forTask =
                new ArrayList<>(TilePolicies.forTask(List.of(), List::of, p -> false));
        forTask.addAll(
                SlotPolicies.forTask(
                        new SlotSources(
                                List.of(SLOT),
                                () -> List.copyOf(parts),
                                p -> IntervalSet.empty(),
                                book,
                                () -> now,
                                1_000,
                                maxRows,
                                false,
                                new FakeSliceSources())));
        return UnitPolicies.of(forTask);
    }

    @Test
    void twoFreshPartsOfOneSlotAreBothHandedOut() {
        assertEquals(SLOT, Slots.slotOf(55));
        parts.add(fresh(40));
        parts.add(fresh(55));
        UnitPolicy freshParts = slots(100).of(UnitKind.INCREMENTAL_FRESH);
        List<WorkItem> out = drain(freshParts);
        assertEquals(2, out.size());
        List<String> read = new ArrayList<>();
        out.forEach(item -> read.add(freshParts.readUnits(item).get().part().orElseThrow()));
        assertEquals(List.of("all_40_40_0", "all_55_55_0"), read);
    }

    // after a rescan the fresh part read is merged into a holding part with the next block
    @Test
    void blocksInFlightAreNotHandedOutAgainWhenARescanFindsThemMerged() {
        parts.add(fresh(40));
        UnitPolicies policies = slots(100);
        UnitPolicy freshParts = policies.of(UnitKind.INCREMENTAL_FRESH);
        UnitPolicy merged = policies.of(UnitKind.INCREMENTAL_MERGED_AWAY);
        WorkItem block40 = freshParts.next().orElseThrow();
        parts.clear();
        parts.add(new Part("all_40_55_1", "all", 40, 55, 1, 20, "m"));
        now += 1_000;
        WorkItem rest = merged.next().orElseThrow();
        ReadUnit unit = merged.readUnits(rest).get();
        assertEquals(IntervalSet.of(55), unit.requiredBlocks(), "block 40 is claimed by its read");
        assertEquals(Optional.empty(), merged.next());
        freshParts.release(block40);
        WorkItem again = merged.next().orElseThrow();
        assertEquals(IntervalSet.of(40), merged.readUnits(again).get().requiredBlocks());
    }

    @Test
    void aCompletedUnitsBlocksArePromotedAndNotHandedOutAgain() {
        parts.add(fresh(40));
        parts.add(fresh(55));
        UnitPolicy freshParts = slots(100).of(UnitKind.INCREMENTAL_FRESH);
        List<WorkItem> out = drain(freshParts);
        freshParts.commit(out.get(0), 10);
        freshParts.completed(out.get(0));
        // the second unit's commit is computed after the first was promoted
        Commit second = freshParts.commit(out.get(1), 10);
        assertEquals(
                Slots.toPositions(SLOT, IntervalSet.parse("40,55")),
                second.slotProgress().positions());
        freshParts.release(out.get(1));
        WorkItem again = freshParts.next().orElseThrow();
        assertEquals("all_55_55_0", freshParts.readUnits(again).get().part().orElseThrow());
        assertEquals(Optional.empty(), freshParts.next());
    }

    @Test
    void aFreshPartReportsItsRows() {
        parts.add(new Part("all_40_40_0", "all", 40, 40, 0, 300, "h"));
        UnitPolicy freshParts = slots(100).of(UnitKind.INCREMENTAL_FRESH);
        assertEquals(300, freshParts.expectedRows(freshParts.next().orElseThrow()));
        assertTrue(slots(100).of(UnitKind.INCREMENTAL_MERGED_AWAY).next().isEmpty());
    }
}
