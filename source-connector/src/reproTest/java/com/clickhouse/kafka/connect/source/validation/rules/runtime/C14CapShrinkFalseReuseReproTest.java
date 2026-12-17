package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * C14: once pruning brings a capped fingerprint list below {@link SlotProgress#MAX_FINGERPRINTS},
 * the block whose fingerprint the cap evicted is checked again, and its unchanged part as inserted
 * stops the task with a false {@code REUSE}.
 *
 * <p>Scenario: slot 5 delivers 1,001 fresh parts, so the cap evicts the fingerprint of block 5 (the
 * lowest), whose part stays active and unchanged. Ten newer parts are merged, and the next commit
 * of the slot drops their fingerprints: 991 are left, the list is no longer capped, and {@link
 * BlockReuseRule} says slot 5 delivered block 5 from another part.
 *
 * <p>Fails until C14 is fixed.
 */
class C14CapShrinkFalseReuseReproTest {

    private static final String P = "202611";
    private static final int SLOT = 5;
    private static final int MERGED = 10;

    private static Part fresh(long block, String hash) {
        return new Part(P + "_" + block + "_" + block + "_0", P, block, block, 0, 1, hash);
    }

    private static Optional<Violation> check(List<Part> active, SlotProgress slot) {
        return new BlockReuseRule()
                .check(
                        Cycles.of(new FakeMetadata())
                                .blocks(active, List.of(slot), List.of())
                                .reuseHistory(Set.of(), Set.of(), 1_000_000)
                                .build());
    }

    @Test
    void anEvictedUnchangedPartStaysUncheckedWhenTheListShrinks() {
        SlotProgress slot = SlotProgress.empty(P, SLOT);
        List<Part> active = new ArrayList<>();
        int q = 0;
        for (; q <= SlotProgress.MAX_FINGERPRINTS; q++) {
            Part read = fresh(Slots.blockAt(SLOT, q), "h" + q);
            active.add(read);
            slot =
                    slot.withBlock(read.minBlock(), IntervalSet.empty())
                            .withFingerprint(read, active);
        }
        Part oldest = active.get(0);
        assertFalse(slot.fingerprints().containsKey(oldest.name()), "the cap evicted block 5");
        assertEquals(Optional.empty(), check(active, slot), "capped: block 5 is not checked");

        // ten newer parts are merged into one; the slot commits its next block
        long from = Slots.blockAt(SLOT, q - MERGED);
        long to = Slots.blockAt(SLOT, q - 1);
        active.removeIf(p -> p.minBlock() >= from);
        active.add(new Part(P + "_" + from + "_" + to + "_1", P, from, to, 1, MERGED, "m"));
        Part next = fresh(Slots.blockAt(SLOT, q), "h" + q);
        active.add(next);
        slot = slot.withBlock(next.minBlock(), IntervalSet.empty()).withFingerprint(next, active);
        assertTrue(active.contains(oldest), "block 5's part is still active and unchanged");

        Optional<Violation> result = check(active, slot);
        assertEquals(
                Optional.empty(),
                result.map(Violation::message),
                "C14: after pruning left "
                        + slot.fingerprints().size()
                        + " fingerprints (below the cap of "
                        + SlotProgress.MAX_FINGERPRINTS
                        + "), the evicted, unchanged part "
                        + oldest.name()
                        + " was taken for a reused block (false REUSE stop)");
    }
}
