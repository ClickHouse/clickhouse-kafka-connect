package com.clickhouse.kafka.connect.source.connect.offsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.PartialCommitException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SliceProgress;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.model.StreamCursor;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class OffsetCodecTest {

    private static final Map<String, Object> KEY = OffsetKeys.slot("shop.orders", "202611", 5);

    private static Plan plan(int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(
                    PlanUnit.tile(
                            i,
                            KeyRange.between(List.of(String.valueOf(i)), false, List.of()),
                            90_000));
        }
        return Plan.of(
                "202610",
                0,
                0,
                IntervalSet.range(1, 5_000),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    @Test
    void keysFollowTheOffsetFormat() {
        assertEquals(
                Map.of("t", "shop.orders", "p", "202610", "sw", 0L, "pi", 0L, "ph", "ab12"),
                OffsetKeys.plan("shop.orders", "202610", 0, 0, "ab12"));
        assertEquals(
                Map.of("t", "shop.orders", "p", "202610", "sw", 1L, "pi", 0L, "u", 3L),
                OffsetKeys.unit("shop.orders", "202610", 1, 0, 3));
        assertEquals(Map.of("t", "shop.orders", "p", "202611", "slot", 5L), KEY);
        assertEquals(
                Map.of("t", "shop.orders", "p", "202611", "slot", 5L, "blk", 661L, "sl", 2L),
                OffsetKeys.slice("shop.orders", "202611", 5, 661, 2));
        assertEquals(
                Map.of("t", "shop.orders", "p", "202611", "slot", 5L, "blk", 661L, "sh", "cd34"),
                OffsetKeys.slicePlan("shop.orders", "202611", 5, 661, "cd34"));
        assertEquals(Map.of("t", "shop.orders", "start", 1L), OffsetKeys.start("shop.orders"));
    }

    @Test
    void storedPlanRoundTrip() {
        StoredPlan entry = StoredPlan.of(plan(3));
        Map<String, Object> key = OffsetKeys.plan("shop.orders", "202610", 0, 0, entry.hash());
        StoredPlan read = OffsetCodec.decodePlan(key, OffsetCodec.encode(entry));
        assertEquals(entry.hash(), read.hash());
        assertEquals(plan(3), read.plan());
    }

    @Test
    void unitProgressRoundTrip() {
        UnitProgress done = UnitProgress.done("ab12", 89_600);
        assertEquals(done, OffsetCodec.decodeUnit(KEY, OffsetCodec.encode(done)).unit());
        assertEquals(
                Map.of("v", 1L, "s", "done", "ph", "ab12", "rows", 89_600L),
                OffsetCodec.encode(done));
    }

    @Test
    void streamCursorRoundTrip() {
        StreamCursor cursor = StreamCursor.at("ab12", "557:1000");
        StreamCursor done = StreamCursor.done("ab12", "560");
        assertEquals(cursor, OffsetCodec.decodeStream(KEY, OffsetCodec.encode(cursor)));
        assertEquals(done, OffsetCodec.decodeStream(KEY, OffsetCodec.encode(done)));
        assertTrue(OffsetCodec.decodeStream(KEY, OffsetCodec.encode(done)).isDone());
    }

    @Test
    void slotProgressRoundTrip() {
        SlotProgress state =
                SlotProgress.of(
                        "202611", 5, IntervalSet.parse("0-41"), Map.of("202611_661_661_0", "f1"));
        assertEquals(state, OffsetCodec.decodeSlot(KEY, OffsetCodec.encode(state)));
        assertEquals("0-41", OffsetCodec.encode(state).get("dl"));
    }

    @Test
    void sliceProgressRoundTrip() {
        SliceProgress done = SliceProgress.done("cd34", 100_000);
        assertEquals(done, OffsetCodec.decodeSlice(KEY, OffsetCodec.encode(done)).slice());
    }

    private static final long HUGE_BLOCK = 661;
    private static final int HUGE_SLOT = Slots.slotOf(HUGE_BLOCK);

    private static Plan slicePlan(long block, int slices) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < slices; i++) {
            list.add(
                    PlanUnit.tile(
                            i,
                            KeyRange.between(
                                    i == 0 ? List.of() : List.of(String.valueOf(i)),
                                    false,
                                    i == slices - 1 ? List.of() : List.of(String.valueOf(i + 1))),
                            90_000));
        }
        return Plan.of(
                "202611",
                0,
                0,
                IntervalSet.of(block),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of("202611_" + block + "_" + block + "_0", "f1"));
    }

    @Test
    void slicePlanRoundTripsAndMustMatchItsKey() {
        StoredPlan entry = StoredPlan.of(slicePlan(HUGE_BLOCK, 3));
        Map<String, Object> key =
                OffsetKeys.slicePlan("shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, entry.hash());
        Map<String, Object> value = OffsetCodec.encodeSlicePlan(entry);
        assertEquals(Map.of("v", 1L, "s", "done", "sp", entry.json()), value);
        assertEquals(entry, OffsetCodec.decodeSlicePlan(key, value));
        StoredPlan other = StoredPlan.of(slicePlan(HUGE_BLOCK, 4));
        StoredPlan otherBlock = StoredPlan.of(slicePlan(HUGE_BLOCK + 16, 3));
        for (Map<String, Object> wrong :
                List.of(
                        OffsetKeys.slicePlan(
                                "shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, other.hash()),
                        OffsetKeys.slicePlan(
                                "shop.orders", "202612", HUGE_SLOT, HUGE_BLOCK, entry.hash()),
                        OffsetKeys.slicePlan(
                                "shop.orders",
                                "202611",
                                HUGE_SLOT + 1,
                                HUGE_BLOCK,
                                entry.hash()))) {
            assertThrows(
                    IdentityConflictException.class,
                    () -> OffsetCodec.decodeSlicePlan(wrong, value),
                    wrong.toString());
        }
        Map<String, Object> keyOfAnotherBlock =
                OffsetKeys.slicePlan(
                        "shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, otherBlock.hash());
        assertThrows(
                IdentityConflictException.class,
                () ->
                        OffsetCodec.decodeSlicePlan(
                                keyOfAnotherBlock, OffsetCodec.encodeSlicePlan(otherBlock)));
    }

    @Test
    void aSliceOfOneRecordCarriesItsPlanInline() {
        StoredPlan entry = StoredPlan.of(slicePlan(HUGE_BLOCK, 3));
        Map<String, Object> key =
                OffsetKeys.slice("shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, 1);
        SliceProgress done = SliceProgress.done(entry.hash(), 1);
        OffsetCodec.DecodedSlice alone =
                OffsetCodec.decodeSlice(key, OffsetCodec.encode(done, entry));
        assertEquals(done, alone.slice());
        assertEquals(Optional.of(entry), alone.inlinePlan());
        assertEquals(
                Optional.empty(),
                OffsetCodec.decodeSlice(key, OffsetCodec.encode(done)).inlinePlan());
        SliceProgress ofAnotherPlan =
                SliceProgress.done(StoredPlan.of(slicePlan(HUGE_BLOCK, 4)).hash(), 1);
        assertThrows(
                IllegalArgumentException.class, () -> OffsetCodec.encode(ofAnotherPlan, entry));
        Map<String, Object> forged = new HashMap<>(OffsetCodec.encode(done, entry));
        forged.put("sh", ofAnotherPlan.slicePlanHash());
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeSlice(key, forged));
        Map<String, Object> ofAnotherBlock =
                OffsetKeys.slice("shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK + 16, 1);
        assertThrows(
                IdentityConflictException.class,
                () -> OffsetCodec.decodeSlice(ofAnotherBlock, OffsetCodec.encode(done, entry)));
    }

    @Test
    void slotValueKeepsItsBlocksBeingSliced() {
        String hash = StoredPlan.of(slicePlan(HUGE_BLOCK, 3)).hash();
        Map<String, Object> key = OffsetKeys.slot("shop.orders", "202611", HUGE_SLOT);
        SlotProgress plain = SlotProgress.empty("202611", HUGE_SLOT);
        assertFalse(OffsetCodec.encode(plain).containsKey("ks"), "unchanged without slices");
        SlotProgress slicing = plain.withSlicing(HUGE_BLOCK, hash, IntervalSet.empty());
        Map<String, Object> value = OffsetCodec.encode(slicing);
        assertEquals("{\"" + HUGE_BLOCK + "\":\"" + hash + "\"}", value.get("ks"));
        SlotProgress read = OffsetCodec.decodeSlot(key, value);
        assertEquals(slicing, read);
        assertEquals(Map.of(HUGE_BLOCK, hash), read.slicing());
        for (String ks :
                List.of(
                        "{\"" + (HUGE_BLOCK + 1) + "\":\"" + hash + "\"}",
                        "{\"" + HUGE_BLOCK + "\":\"ab12\"}",
                        "{\"x\":\"" + hash + "\"}")) {
            Map<String, Object> wrong = new HashMap<>(value);
            wrong.put("ks", ks);
            assertThrows(
                    IdentityConflictException.class, () -> OffsetCodec.decodeSlot(key, wrong), ks);
        }
        Map<String, Object> deliveredAndSlicing = new HashMap<>(value);
        deliveredAndSlicing.put(
                "dl", plain.withBlock(HUGE_BLOCK, IntervalSet.empty()).positions().toString());
        assertThrows(
                IdentityConflictException.class,
                () -> OffsetCodec.decodeSlot(key, deliveredAndSlicing));
    }

    @Test
    void alterOffsetsChecksSlicePlansAndSlices() {
        StoredPlan entry = StoredPlan.of(slicePlan(HUGE_BLOCK, 3));
        Map<String, Object> key =
                OffsetKeys.slicePlan("shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, entry.hash());
        OffsetEntries.check("shop.orders", key, OffsetCodec.encodeSlicePlan(entry));
        Map<String, Object> other =
                OffsetCodec.encodeSlicePlan(StoredPlan.of(slicePlan(HUGE_BLOCK, 4)));
        assertThrows(
                IdentityConflictException.class,
                () -> OffsetEntries.check("shop.orders", key, other));
        Map<String, Object> slice =
                OffsetKeys.slice("shop.orders", "202611", HUGE_SLOT, HUGE_BLOCK, 0);
        OffsetEntries.check(
                "shop.orders",
                slice,
                OffsetCodec.encode(SliceProgress.done(entry.hash(), 1), entry));
    }

    @Test
    void emptyStartSetRoundTrips() {
        StartSet empty = StartSet.of(Map.of());
        StartSet read = OffsetCodec.decodeStart(KEY, OffsetCodec.encode(empty));
        assertEquals(empty, read);
        assertTrue(read.blocksByPartition().isEmpty());
        StartSet some = StartSet.of(Map.of("202611", IntervalSet.parse("1-41")));
        assertEquals(some, OffsetCodec.decodeStart(KEY, OffsetCodec.encode(some)));
    }

    @Test
    void sweepEntryRoundTrips() {
        Map<String, Object> key = OffsetKeys.sweep("shop.orders", "202610", 0);
        assertEquals(Map.of("t", "shop.orders", "p", "202610", "sw", 0L), key);
        StoredPlan first = StoredPlan.of(plan(3));
        StoredPlan second = StoredPlan.of(plan(4));
        Map<String, Object> value = OffsetCodec.encodeSweep(List.of(first, second));
        assertEquals(
                Map.of("v", 1L, "s", "done", "phs", first.hash() + "," + second.hash()), value);
        assertEquals(List.of(first.hash(), second.hash()), OffsetCodec.decodeSweep(key, value));
    }

    @Test
    void sweepEntryRefusesAMalformedHashList() {
        Map<String, Object> key = OffsetKeys.sweep("shop.orders", "202610", 0);
        String hash = StoredPlan.of(plan(3)).hash();
        for (String phs :
                List.of(
                        "",
                        "ab12",
                        hash + "," + hash,
                        hash + ",",
                        hash.toUpperCase(java.util.Locale.ROOT))) {
            Map<String, Object> value = new HashMap<>(Map.of("v", 1L, "s", "done", "phs", phs));
            assertThrows(
                    IdentityConflictException.class,
                    () -> OffsetCodec.decodeSweep(key, value),
                    phs);
        }
    }

    @Test
    void alterOffsetsChecksASweepEntry() {
        Map<String, Object> key = OffsetKeys.sweep("shop.orders", "202610", 0);
        OffsetEntries.check(
                "shop.orders", key, OffsetCodec.encodeSweep(List.of(StoredPlan.of(plan(3)))));
        assertThrows(
                IdentityConflictException.class,
                () ->
                        OffsetEntries.check(
                                "shop.orders", key, Map.of("v", 1L, "s", "done", "phs", "x")));
    }

    @Test
    void committedPartialStops() {
        assertThrows(
                PartialCommitException.class,
                () -> OffsetCodec.decodeUnit(KEY, OffsetCodec.partial()));
    }

    @Test
    void unknownVersionStops() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 1)));
        value.put("v", 2L);
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(KEY, value));
    }

    @Test
    void missingVersionStops() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 1)));
        value.remove("v");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(KEY, value));
    }

    @Test
    void unknownFieldStops() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 1)));
        value.put("extra", "x");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(KEY, value));
    }

    @Test
    void decoderAcceptsIntegerAndLong() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 7)));
        value.put("v", 1);
        value.put("rows", 7);
        assertEquals(UnitProgress.done("ab12", 7), OffsetCodec.decodeUnit(KEY, value).unit());
    }

    @Test
    void oversizedValueStops() {
        Map<String, Object> value =
                new HashMap<>(
                        OffsetCodec.encode(
                                SlotProgress.of("202611", 5, IntervalSet.empty(), Map.of())));
        value.put("fp", "{\"p\":\"" + "x".repeat(OffsetCodec.MAX_VALUE_BYTES) + "\"}");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeSlot(KEY, value));
    }

    @Test
    void unitOffsetsReferenceThePlanByHash() {
        assertFalse(OffsetCodec.encode(UnitProgress.done("ab12", 89_600)).containsKey("pp"));
    }

    @Test
    void committedOffsetsHoldOnePlanCopyPlusConstantPerUnit() {
        Plan plan = plan(800);
        StoredPlan entry = StoredPlan.of(plan);
        long unitBytes = 0;
        for (PlanUnit unit : plan.units()) {
            unitBytes +=
                    OffsetCodec.serializedBytes(
                            OffsetCodec.encode(
                                    UnitProgress.done(entry.hash(), unit.estimatedRows())));
        }
        assertTrue(unitBytes <= 800 * 200, unitBytes + " bytes for 800 unit offsets");
        assertTrue(
                OffsetCodec.serializedBytes(OffsetCodec.encode(entry))
                        < OffsetCodec.MAX_VALUE_BYTES);
    }

    @Test
    void wrongPlanHashStops() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(StoredPlan.of(plan(2))));
        Map<String, Object> key =
                OffsetKeys.plan("shop.orders", "202610", 0, 0, "00000000000000000000000000000000");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodePlan(key, value));
    }

    @Test
    void sizeIsMeasuredAsConnectWritesIt() {
        // {"pp":"\"\""}: each quote inside a string costs two bytes
        assertEquals(13, OffsetCodec.serializedBytes(Map.of("pp", "\"\"")));
        assertEquals(10, OffsetCodec.serializedBytes(Map.of("p", "\u00e9")));
    }

    @Test
    void planOverTheCapIsRefusedWhenStored() {
        List<PlanUnit> units = new ArrayList<>();
        String longKey = "x".repeat(200);
        for (int i = 0; i < Plan.MAX_UNITS; i++) {
            units.add(
                    PlanUnit.tile(i, KeyRange.between(List.of(longKey + i), false, List.of()), 1));
        }
        Plan plan = Plan.of("202610", 0, 0, IntervalSet.of(1), List.of(), units, Map.of());
        assertThrows(IllegalArgumentException.class, () -> StoredPlan.of(plan));
    }

    @Test
    void inlinePlanMustMatchItsHash() {
        StoredPlan entry = StoredPlan.of(plan(2));
        Map<String, Object> key = OffsetKeys.unit("shop.orders", "202610", 0, 0, 1);
        Map<String, Object> value =
                new HashMap<>(OffsetCodec.encode(UnitProgress.done(entry.hash(), 1), entry));
        OffsetCodec.DecodedUnit decoded = OffsetCodec.decodeUnit(key, value);
        assertEquals(UnitProgress.done(entry.hash(), 1), decoded.unit());
        assertEquals(Optional.of(entry), decoded.inlinePlan());
        value.put("ph", "00000000000000000000000000000000");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(key, value));
        value.remove("ph");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(key, value));
    }

    @Test
    void decodeUnitReturnsItsInlinePlan() {
        StoredPlan entry = StoredPlan.of(plan(2));
        Map<String, Object> key = OffsetKeys.unit("shop.orders", "202610", 0, 0, 1);
        OffsetCodec.DecodedUnit decoded =
                OffsetCodec.decodeUnit(
                        key, OffsetCodec.encode(UnitProgress.done(entry.hash(), 1), entry));
        assertEquals(entry, decoded.inlinePlan().orElseThrow());
        assertEquals(
                Optional.empty(),
                OffsetCodec.decodeUnit(KEY, OffsetCodec.encode(UnitProgress.done("ab12", 1)))
                        .inlinePlan());
    }

    @Test
    void negativeRowCountIsUnreadable() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 1)));
        value.put("rows", -1L);
        IdentityConflictException e =
                assertThrows(
                        IdentityConflictException.class, () -> OffsetCodec.decodeUnit(KEY, value));
        assertTrue(e.getMessage().contains("unit progress unreadable"), e.getMessage());
        assertTrue(e.getCause() instanceof IllegalArgumentException, String.valueOf(e.getCause()));
    }

    @Test
    void inlinePlanMustMatchTheUnitKey() {
        StoredPlan entry = StoredPlan.of(plan(2));
        Map<String, Object> otherSweep = OffsetKeys.unit("shop.orders", "202610", 5, 0, 1);
        Map<String, Object> value = OffsetCodec.encode(UnitProgress.done(entry.hash(), 1), entry);
        assertThrows(
                IdentityConflictException.class, () -> OffsetCodec.decodeUnit(otherSweep, value));
    }

    @Test
    void planMustMatchItsKey() {
        StoredPlan entry = StoredPlan.of(plan(2));
        Map<String, Object> wrongPartition =
                OffsetKeys.plan("shop.orders", "202611", 0, 0, entry.hash());
        Map<String, Object> wrongIndex =
                OffsetKeys.plan("shop.orders", "202610", 0, 3, entry.hash());
        assertThrows(
                IdentityConflictException.class,
                () -> OffsetCodec.decodePlan(wrongPartition, OffsetCodec.encode(entry)));
        assertThrows(
                IdentityConflictException.class,
                () -> OffsetCodec.decodePlan(wrongIndex, OffsetCodec.encode(entry)));
    }

    @Test
    void malformedPlanJsonStopsWithIdentity() {
        String json = OffsetCodec.encode(StoredPlan.of(plan(1))).get("pp").toString();
        List<String> broken =
                List.of(
                        json.replace("\"fp\":{}", "\"fp\":{\"a\":1}"),
                        json.replace("\"kc\":[[\"id\",\"UInt64\"]]", "\"kc\":[1]"),
                        json.replace("\"sw\":0", "\"sw\":99999999999"),
                        json + "garbage",
                        json.replace("{\"cs\"", "{\"p\":\"x\",\"cs\""),
                        "null");
        for (String text : broken) {
            assertTrue(!text.equals(json), "replacement didn't apply: " + text);
            Map<String, Object> value = new HashMap<>(OffsetCodec.encode(StoredPlan.of(plan(1))));
            value.put("pp", text);
            Map<String, Object> key =
                    OffsetKeys.plan("shop.orders", "202610", 0, 0, PlanHash.of(text));
            assertThrows(
                    IdentityConflictException.class,
                    () -> OffsetCodec.decodePlan(key, value),
                    text);
        }
    }

    @Test
    void nullJsonIsUnreadable() {
        Map<String, Object> value =
                new HashMap<>(
                        OffsetCodec.encode(
                                SlotProgress.of("202611", 5, IntervalSet.empty(), Map.of())));
        value.put("fp", "null");
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeSlot(KEY, value));
    }

    @Test
    void versionMustBeAnInteger() {
        Map<String, Object> value = new HashMap<>(OffsetCodec.encode(UnitProgress.done("ab12", 1)));
        value.put("v", 1.0);
        assertThrows(IdentityConflictException.class, () -> OffsetCodec.decodeUnit(KEY, value));
    }
}
