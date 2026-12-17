package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import java.util.ArrayList;
import java.util.List;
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

    // a block with committed key slices is the slot's: no closed set may take it, whatever plans it
    @Test
    void aBlockBeingSlicedIsTheSlotsInEveryClosedSetCheck() {
        int slot = Slots.slotOf(661);
        SlotProgress progress = SlotProgress.empty("202611", slot);
        SlotProgress slicing = progress.withSlicing(661, "h1", IntervalSet.empty());
        assertEquals(Map.of(661L, "h1"), slicing.slicing());
        assertFalse(slicing.contains(661), "not delivered yet");
        assertTrue(slicing.positions().isEmpty());
        assertEquals(IntervalSet.of(661), slicing.deliveredWithin(IntervalSet.range(600, 700)));
        assertEquals(IntervalSet.empty(), slicing.deliveredWithin(IntervalSet.range(1, 600)));
        SlotProgress delivered = slicing.withBlock(661, IntervalSet.empty());
        assertTrue(delivered.slicing().isEmpty(), "the last slice ends the slicing");
        assertTrue(delivered.contains(661));
        assertNotEquals(progress, slicing);
        assertThrows(
                IdentityConflictException.class,
                () -> progress.withSlicing(662, "h1", IntervalSet.empty()));
        assertThrows(
                IdentityConflictException.class,
                () -> progress.withSlicing(661, "h1", IntervalSet.range(600, 700)));
        assertThrows(
                IdentityConflictException.class,
                () -> delivered.withSlicing(661, "h1", IntervalSet.empty()));
        assertThrows(
                IdentityConflictException.class,
                () -> slicing.withSlicing(661, "h2", IntervalSet.empty()));
        assertSame(slicing, slicing.withSlicing(661, "h1", IntervalSet.empty()));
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

    private static Part fresh(long block, String hash) {
        return new Part("202611_" + block + "_" + block + "_0", "202611", block, block, 0, 1, hash);
    }

    private static Part part(String name, long min, long max, long level) {
        return new Part(name, "202611", min, max, level, 10, "m");
    }

    @Test
    void aFreshPartsFingerprintIsKeptWhileItIsActive() {
        Part read = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withFingerprint(read, List.of(read));
        assertEquals(Map.of("202611_5_5_0", "h5"), slot5.fingerprints());
        assertEquals(slot5.fingerprints(), slot5.withFingerprints(List.of(read)).fingerprints());
    }

    @Test
    void aFingerprintGoesOnceAMergeOrAMutationHoldsItsBlock() {
        Part read = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withFingerprint(read, List.of(read));
        assertEquals(
                Map.of(),
                slot5.withFingerprints(List.of(part("202611_1_9_1", 1, 9, 1))).fingerprints());
        assertEquals(
                Map.of(),
                slot5.withFingerprints(List.of(part("202611_5_5_0_7", 5, 5, 0))).fingerprints());
    }

    @Test
    void aFingerprintStaysWhileNoActivePartHoldsItsBlock() {
        // a detached or reloading table shows no parts for a moment
        Part read = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withBlock(5, IntervalSet.empty())
                        .withFingerprint(read, List.of(read));
        assertEquals(slot5.fingerprints(), slot5.withFingerprints(List.of()).fingerprints());
    }

    @Test
    void fingerprintsAreCappedToTheNewestBlocks() {
        SlotProgress slot5 = SlotProgress.empty("202611", 5);
        List<Part> active = new ArrayList<>();
        for (long q = 0; q <= SlotProgress.MAX_FINGERPRINTS; q++) {
            Part read = fresh(Slots.blockAt(5, q), "h" + q);
            active.add(read);
            slot5 =
                    slot5.withBlock(read.minBlock(), IntervalSet.empty())
                            .withFingerprint(read, active);
        }
        assertEquals(SlotProgress.MAX_FINGERPRINTS, slot5.fingerprints().size());
        assertFalse(slot5.fingerprints().containsKey("202611_5_5_0"), "the lowest block went");
        assertTrue(slot5.fingerprintsAreCapped());
        assertEquals(Slots.blockAt(5, 1), slot5.lowestFingerprintedBlock().getAsLong());
    }

    // a block waiting mid-slices behind tiles while newer blocks are read keeps its fingerprint
    @Test
    void aBlockBeingSlicedKeepsItsFingerprintPastTheCap() {
        Part sliced = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withSlicing(5, "sh", IntervalSet.empty())
                        .withFingerprint(sliced, List.of(sliced));
        List<Part> active = new ArrayList<>(List.of(sliced));
        for (long q = 1; q <= SlotProgress.MAX_FINGERPRINTS + 1; q++) {
            Part read = fresh(Slots.blockAt(5, q), "h" + q);
            active.add(read);
            slot5 =
                    slot5.withBlock(read.minBlock(), IntervalSet.empty())
                            .withFingerprint(read, active);
        }
        assertEquals("h5", slot5.fingerprints().get("202611_5_5_0"), "kept with its slices");
        assertEquals(SlotProgress.MAX_FINGERPRINTS + 1, slot5.fingerprints().size());
        assertFalse(
                slot5.fingerprints().containsKey(fresh(Slots.blockAt(5, 1), "").name()),
                "the oldest delivered block went");
        assertTrue(slot5.fingerprintsAreCapped());
        assertEquals(Slots.blockAt(5, 2), slot5.lowestFingerprintedBlock().getAsLong());
        SlotProgress delivered = slot5.withBlock(5, IntervalSet.empty()).withFingerprints(active);
        assertFalse(delivered.fingerprints().containsKey("202611_5_5_0"), "capped once delivered");
    }

    @Test
    void aBlockBeingSlicedKeepsItsFingerprintWhenAMergeHoldsIt() {
        Part sliced = fresh(5, "h5");
        SlotProgress slot5 =
                SlotProgress.empty("202611", 5)
                        .withSlicing(5, "sh", IntervalSet.empty())
                        .withFingerprint(sliced, List.of(sliced));
        List<Part> merged = List.of(part("202611_1_9_1", 1, 9, 1));
        assertEquals(Map.of("202611_5_5_0", "h5"), slot5.withFingerprints(merged).fingerprints());
        assertEquals(
                Map.of(),
                slot5.withBlock(5, IntervalSet.empty()).withFingerprints(merged).fingerprints(),
                "goes once the block is delivered");
    }

    // only delivered blocks' fingerprints are capped, so only they count for the cap
    @Test
    void theCapCountsOnlyDeliveredBlocks() {
        Map<String, String> fingerprints = new java.util.HashMap<>();
        Map<Long, String> slicing = new java.util.HashMap<>();
        for (long q = 0; q < SlotProgress.MAX_FINGERPRINTS; q++) {
            long block = Slots.blockAt(5, q);
            fingerprints.put(fresh(block, "").name(), "h" + q);
            if (q < 3) {
                slicing.put(block, "sh" + q);
            }
        }
        IntervalSet.Builder delivered = IntervalSet.builder();
        delivered.add(3, SlotProgress.MAX_FINGERPRINTS - 1);
        SlotProgress slot5 = SlotProgress.of("202611", 5, delivered.build(), fingerprints, slicing);
        assertFalse(slot5.fingerprintsAreCapped(), "three of them are blocks being sliced");
        assertEquals(Slots.blockAt(5, 3), slot5.lowestFingerprintedBlock().getAsLong());
    }
}
