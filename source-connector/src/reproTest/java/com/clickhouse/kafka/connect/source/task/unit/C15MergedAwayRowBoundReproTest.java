package com.clickhouse.kafka.connect.source.task.unit;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.task.unit.slot.FakeSliceSources;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBook;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotPolicies;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotSources;
import com.clickhouse.kafka.connect.source.task.unit.tile.TilePolicies;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * C15: a merged-away unit has no row bound, so a huge insert merged before its slot read it is read
 * beside other units and the task holds more than {@code reader.threads} × W rows.
 *
 * <p>Scenario: W = 100,000. One insert of 1,000,000 rows (block {@code huge}, slot 5) is merged
 * with a 50-row block of another slot before the slot's scan sees it fresh, as after a restart or
 * between two scans. The task's policies are asked for work the way {@code TaskLoop.next()} asks,
 * and {@code TaskLoop} reads a unit alone only when {@code expectedRows > W}. Every unit the
 * policies hand out must either be bounded by W rows or say it is above W, so it is read alone. Now
 * the merged-away unit of the whole 1,000,000-row block reports {@code expectedRows == 0}, so it is
 * read in parallel with other units.
 *
 * <p>Fails until C15 is fixed.
 */
class C15MergedAwayRowBoundReproTest {

    private static final int SLOT = 5;
    private static final long W = 100_000;
    private static final long HUGE_INSERT_ROWS = 1_000_000;
    private static final long OTHER_SLOT_ROWS = 50;

    @Test
    void aHugeMergedAwayBlockIsBoundedOrReadAlone() {
        long huge = Slots.blockAt(SLOT, 0);
        long other = huge + 1;
        assertTrue(Slots.slotOf(other) != SLOT, "setup: the other block is another slot's");
        Part holding =
                new Part(
                        "p_" + huge + "_" + other + "_1",
                        "p",
                        huge,
                        other,
                        1,
                        HUGE_INSERT_ROWS + OTHER_SLOT_ROWS,
                        "merged");
        List<Part> parts = new ArrayList<>(List.of(holding));
        SlotSources sources =
                new SlotSources(
                        List.of(SLOT),
                        () -> parts,
                        p -> IntervalSet.empty(),
                        new SlotBook(SlotProgress::empty),
                        () -> 0L,
                        0,
                        W,
                        true,
                        new FakeSliceSources());
        List<UnitPolicy> forTask =
                new ArrayList<>(TilePolicies.forTask(List.of(), () -> parts, plan -> false));
        forTask.addAll(SlotPolicies.forTask(sources));
        UnitPolicies policies = UnitPolicies.of(forTask);

        List<String> handedOut = new ArrayList<>();
        for (UnitPolicy policy : policies.byPriority()) {
            for (Optional<WorkItem> item = policy.next(); item.isPresent(); item = policy.next()) {
                WorkItem picked = item.get();
                long expected = policy.expectedRows(picked);
                handedOut.add(picked + " expectedRows=" + expected);
                if (picked.kind() == UnitKind.INCREMENTAL_MERGED_AWAY) {
                    // its only pending block is the 1,000,000-row insert: it must be read alone
                    assertTrue(
                            expected > W,
                            "C15: merged-away unit "
                                    + picked.id()
                                    + " holds the whole "
                                    + HUGE_INSERT_ROWS
                                    + "-row insert but reports expectedRows="
                                    + expected
                                    + " <= W="
                                    + W
                                    + ", so TaskLoop reads it beside other units (more than"
                                    + " reader.threads x W rows held)");
                } else if (picked.kind() == UnitKind.KEY_SLICE) {
                    assertTrue(
                            expected <= W,
                            "C15: key slice " + picked.id() + " estimates " + expected + " > W");
                }
            }
        }
        assertTrue(
                !handedOut.isEmpty(),
                "setup: the huge block must be handed out as some unit: " + handedOut);
    }
}
