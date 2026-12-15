package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class SlotProgressTest {

    @Test
    void slotNeverClaimsAClosedSetBlock() {
        SlotProgress slot5 = SlotProgress.empty("202611", 5);
        assertThrows(
                IdentityConflictException.class,
                () -> slot5.withBlock(5, IntervalSet.range(1, 10)));
    }

    @Test
    void slotNeverClaimsAnotherSlotsBlock() {
        SlotProgress slot5 = SlotProgress.empty("202611", 5);
        assertThrows(
                IdentityConflictException.class, () -> slot5.withBlock(6, IntervalSet.empty()));
    }

    @Test
    void deliveredSetsOfDifferentSlotsAreDisjoint() {
        Random random = new Random(7);
        SlotProgress[] slots = new SlotProgress[Slots.COUNT];
        for (int s = 0; s < Slots.COUNT; s++) {
            slots[s] = SlotProgress.empty("202611", s);
        }
        for (int i = 0; i < 5_000; i++) {
            long block = random.nextInt(20_000);
            int s = Slots.slotOf(block);
            slots[s] = slots[s].withBlock(block, IntervalSet.empty());
        }
        for (long block = 0; block < 20_000; block++) {
            int owners = 0;
            for (SlotProgress slot : slots) {
                owners += slot.contains(block) ? 1 : 0;
            }
            assertTrue(owners <= 1, "block " + block + " in " + owners + " slots");
        }
    }

    @Test
    void blocksAreKeptAsSlotPositions() {
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withBlock(20, IntervalSet.empty())
                        .withBlock(35, IntervalSet.empty());
        assertEquals("0-2", slot5.positions().toString());
        SlotProgress read = SlotProgress.of("202611", 5, slot5.positions(), Map.of());
        assertTrue(read.contains(20));
        assertFalse(read.contains(21));
        assertFalse(read.contains(50));
    }

    @Test
    void deliveredSetOnlyGrows() {
        SlotProgress before = SlotProgress.empty("202611", 5).withBlock(5, IntervalSet.empty());
        SlotProgress after = before.withBlock(20, IntervalSet.empty());
        assertTrue(after.contains(5));
        assertTrue(after.contains(20));
        assertFalse(before.contains(20));
        assertSame(after, after.withBlock(20, IntervalSet.empty()));
    }

    @Test
    void blocksAreInBlockSpace() {
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withBlock(20, IntervalSet.empty());
        assertEquals(IntervalSet.of(5, 20), slot5.blocks());
    }

    @Test
    void equalSetsAreEqual() {
        assertEquals(
                SlotProgress.empty("202611", 5).withBlock(5, IntervalSet.empty()),
                SlotProgress.empty("202611", 5).withBlock(5, IntervalSet.empty()));
    }
}
