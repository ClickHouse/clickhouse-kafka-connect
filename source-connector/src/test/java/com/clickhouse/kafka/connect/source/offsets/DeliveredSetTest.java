package com.clickhouse.kafka.connect.source.offsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.guard.StopException;
import com.clickhouse.kafka.connect.source.guard.StopReason;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class DeliveredSetTest {

    @Test
    void slotNeverClaimsAClosedSetBlock() {
        DeliveredSet slot5 = DeliveredSet.empty("202611", 5);
        StopException e =
                assertThrows(
                        StopException.class, () -> slot5.withBlock(5, IntervalSet.range(1, 10)));
        assertEquals(StopReason.IDENTITY, e.reason());
    }

    @Test
    void slotNeverClaimsAnotherSlotsBlock() {
        DeliveredSet slot5 = DeliveredSet.empty("202611", 5);
        StopException e =
                assertThrows(StopException.class, () -> slot5.withBlock(6, IntervalSet.empty()));
        assertEquals(StopReason.IDENTITY, e.reason());
    }

    @Test
    void deliveredSetsOfDifferentSlotsAreDisjoint() {
        Random random = new Random(7);
        DeliveredSet[] slots = new DeliveredSet[Slots.COUNT];
        for (int s = 0; s < Slots.COUNT; s++) {
            slots[s] = DeliveredSet.empty("202611", s);
        }
        for (int i = 0; i < 5_000; i++) {
            long block = random.nextInt(20_000);
            int s = Slots.slotOf(block);
            slots[s] = slots[s].withBlock(block, IntervalSet.empty());
        }
        for (long block = 0; block < 20_000; block++) {
            int owners = 0;
            for (DeliveredSet slot : slots) {
                owners += slot.contains(block) ? 1 : 0;
            }
            assertTrue(owners <= 1, "block " + block + " in " + owners + " slots");
        }
    }

    @Test
    void blocksRoundTripThroughSlotSpace() {
        DeliveredSet slot5 =
                DeliveredSet.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withBlock(20, IntervalSet.empty())
                        .withBlock(35, IntervalSet.empty());
        SlotState state = slot5.toState(Map.of());
        assertEquals("0-2", state.deliveredPositions().toString());
        DeliveredSet read = DeliveredSet.of("202611", 5, state);
        assertTrue(read.contains(20));
        assertFalse(read.contains(21));
        assertFalse(read.contains(50));
    }

    @Test
    void deliveredSetOnlyGrows() {
        DeliveredSet before = DeliveredSet.empty("202611", 5).withBlock(5, IntervalSet.empty());
        DeliveredSet after = before.withBlock(20, IntervalSet.empty());
        assertTrue(after.contains(5));
        assertTrue(after.contains(20));
        assertFalse(before.contains(20));
        assertSame(after, after.withBlock(20, IntervalSet.empty()));
    }

    @Test
    void blocksAreInBlockSpace() {
        DeliveredSet slot5 =
                DeliveredSet.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withBlock(20, IntervalSet.empty());
        assertEquals(IntervalSet.of(5, 20), slot5.blocks());
    }

    @Test
    void equalSetsAreEqual() {
        assertEquals(
                DeliveredSet.empty("202611", 5).withBlock(5, IntervalSet.empty()),
                DeliveredSet.empty("202611", 5).withBlock(5, IntervalSet.empty()));
    }
}
