package com.clickhouse.kafka.connect.source.offsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.guard.StopException;
import com.clickhouse.kafka.connect.source.guard.StopReason;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OffsetValuesTest {

    private static final Map<String, Object> KEY = OffsetKeys.slot("shop.orders", "202611", 5);

    private static Plan plan(int units) {
        List<Plan.Unit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(
                    Plan.Unit.tile(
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

    private static StopReason stopReason(Runnable decode) {
        return assertThrows(StopException.class, decode::run).reason();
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
    void planEntryRoundTrip() {
        PlanEntry entry = PlanEntry.of(plan(3));
        Map<String, Object> key = OffsetKeys.plan("shop.orders", "202610", 0, 0, entry.hash());
        PlanEntry read = PlanEntry.from(key, entry.toOffset());
        assertEquals(entry.hash(), read.hash());
        assertEquals(plan(3), read.plan());
    }

    @Test
    void unitDoneRoundTrip() {
        UnitDone done = UnitDone.of("ab12", 89_600);
        assertEquals(done, UnitDone.from(KEY, done.toOffset()));
        assertEquals(Map.of("v", 1L, "s", "done", "ph", "ab12", "rows", 89_600L), done.toOffset());
    }

    @Test
    void streamProgressRoundTrip() {
        StreamProgress cursor = StreamProgress.cursor("ab12", "557:1000");
        StreamProgress done = StreamProgress.done("ab12", "560");
        assertEquals(cursor, StreamProgress.from(KEY, cursor.toOffset()));
        assertEquals(done, StreamProgress.from(KEY, done.toOffset()));
        assertTrue(StreamProgress.from(KEY, done.toOffset()).isDone());
    }

    @Test
    void slotStateRoundTrip() {
        SlotState state = SlotState.of(IntervalSet.parse("0-41"), Map.of("202611_661_661_0", "f1"));
        assertEquals(state, SlotState.from(KEY, state.toOffset()));
        assertEquals("0-41", state.toOffset().get("dl"));
    }

    @Test
    void sliceDoneRoundTrip() {
        SliceDone done = SliceDone.of("cd34", 100_000);
        assertEquals(done, SliceDone.from(KEY, done.toOffset()));
    }

    @Test
    void emptyStartEntryRoundTrips() {
        StartEntry empty = StartEntry.of(Map.of());
        StartEntry read = StartEntry.from(KEY, empty.toOffset());
        assertEquals(empty, read);
        assertTrue(read.startSets().isEmpty());
        StartEntry some = StartEntry.of(Map.of("202611", IntervalSet.parse("1-41")));
        assertEquals(some, StartEntry.from(KEY, some.toOffset()));
    }

    @Test
    void committedPartialStops() {
        assertEquals(
                StopReason.PARTIAL_OFFSET,
                stopReason(() -> UnitDone.from(KEY, OffsetValues.partial())));
    }

    @Test
    void unknownVersionStops() {
        Map<String, Object> value = new HashMap<>(UnitDone.of("ab12", 1).toOffset());
        value.put("v", 2L);
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(KEY, value)));
    }

    @Test
    void missingVersionStops() {
        Map<String, Object> value = new HashMap<>(UnitDone.of("ab12", 1).toOffset());
        value.remove("v");
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(KEY, value)));
    }

    @Test
    void unknownFieldStops() {
        Map<String, Object> value = new HashMap<>(UnitDone.of("ab12", 1).toOffset());
        value.put("extra", "x");
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(KEY, value)));
    }

    @Test
    void decoderAcceptsIntegerAndLong() {
        Map<String, Object> value = new HashMap<>(UnitDone.of("ab12", 7).toOffset());
        value.put("v", 1);
        value.put("rows", 7);
        assertEquals(UnitDone.of("ab12", 7), UnitDone.from(KEY, value));
    }

    @Test
    void oversizedValueStops() {
        Map<String, Object> value =
                new HashMap<>(SlotState.of(IntervalSet.empty(), Map.of()).toOffset());
        value.put("fp", "{\"p\":\"" + "x".repeat(OffsetValues.MAX_VALUE_BYTES) + "\"}");
        assertEquals(StopReason.IDENTITY, stopReason(() -> SlotState.from(KEY, value)));
    }

    @Test
    void unitOffsetsReferenceThePlanByHash() {
        assertFalse(UnitDone.of("ab12", 89_600).toOffset().containsKey("pp"));
    }

    @Test
    void committedOffsetsHoldOnePlanCopyPlusConstantPerUnit() {
        Plan plan = plan(800);
        PlanEntry entry = PlanEntry.of(plan);
        long unitBytes = 0;
        for (Plan.Unit unit : plan.units()) {
            unitBytes +=
                    OffsetValues.serializedBytes(
                            UnitDone.of(entry.hash(), unit.estimatedRows()).toOffset());
        }
        assertTrue(unitBytes <= 800 * 200, unitBytes + " bytes for 800 unit offsets");
        assertTrue(OffsetValues.serializedBytes(entry.toOffset()) < OffsetValues.MAX_VALUE_BYTES);
    }

    @Test
    void wrongPlanHashStops() {
        Map<String, Object> value = new HashMap<>(PlanEntry.of(plan(2)).toOffset());
        Map<String, Object> key =
                OffsetKeys.plan("shop.orders", "202610", 0, 0, "00000000000000000000000000000000");
        assertEquals(StopReason.IDENTITY, stopReason(() -> PlanEntry.from(key, value)));
    }

    @Test
    void sizeIsMeasuredAsConnectWritesIt() {
        // {"pp":"\"\""}: each quote inside a string costs two bytes
        assertEquals(13, OffsetValues.serializedBytes(Map.of("pp", "\"\"")));
        assertEquals(10, OffsetValues.serializedBytes(Map.of("p", "\u00e9")));
    }

    @Test
    void planEntryOverTheCapIsRefusedWhenWritten() {
        List<Plan.Unit> units = new ArrayList<>();
        String longKey = "x".repeat(200);
        for (int i = 0; i < Plan.MAX_UNITS; i++) {
            units.add(
                    Plan.Unit.tile(i, KeyRange.between(List.of(longKey + i), false, List.of()), 1));
        }
        Plan plan = Plan.of("202610", 0, 0, IntervalSet.of(1), List.of(), units, Map.of());
        assertThrows(IllegalArgumentException.class, () -> PlanEntry.of(plan));
    }

    @Test
    void inlinePlanMustMatchItsHash() {
        PlanEntry entry = PlanEntry.of(plan(2));
        Map<String, Object> key = OffsetKeys.unit("shop.orders", "202610", 0, 0, 1);
        Map<String, Object> value = new HashMap<>(UnitDone.withInlinePlan(entry, 1).toOffset());
        assertEquals(UnitDone.withInlinePlan(entry, 1), UnitDone.from(key, value));
        value.put("ph", "00000000000000000000000000000000");
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(key, value)));
        value.remove("ph");
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(key, value)));
    }

    @Test
    void inlinePlanMustMatchTheUnitKey() {
        PlanEntry entry = PlanEntry.of(plan(2));
        Map<String, Object> otherSweep = OffsetKeys.unit("shop.orders", "202610", 5, 0, 1);
        Map<String, Object> value = UnitDone.withInlinePlan(entry, 1).toOffset();
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(otherSweep, value)));
    }

    @Test
    void planMustMatchItsKey() {
        PlanEntry entry = PlanEntry.of(plan(2));
        Map<String, Object> wrongPartition =
                OffsetKeys.plan("shop.orders", "202611", 0, 0, entry.hash());
        Map<String, Object> wrongIndex =
                OffsetKeys.plan("shop.orders", "202610", 0, 3, entry.hash());
        assertEquals(
                StopReason.IDENTITY,
                stopReason(() -> PlanEntry.from(wrongPartition, entry.toOffset())));
        assertEquals(
                StopReason.IDENTITY,
                stopReason(() -> PlanEntry.from(wrongIndex, entry.toOffset())));
    }

    @Test
    void malformedPlanJsonStopsWithIdentity() {
        String json = PlanEntry.of(plan(1)).toOffset().get("pp").toString();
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
            Map<String, Object> value = new HashMap<>(PlanEntry.of(plan(1)).toOffset());
            value.put("pp", text);
            Map<String, Object> key =
                    OffsetKeys.plan("shop.orders", "202610", 0, 0, PlanHash.of(text));
            assertEquals(StopReason.IDENTITY, stopReason(() -> PlanEntry.from(key, value)), text);
        }
    }

    @Test
    void nullJsonIsUnreadable() {
        Map<String, Object> value =
                new HashMap<>(SlotState.of(IntervalSet.empty(), Map.of()).toOffset());
        value.put("fp", "null");
        assertEquals(StopReason.IDENTITY, stopReason(() -> SlotState.from(KEY, value)));
    }

    @Test
    void versionMustBeAnInteger() {
        Map<String, Object> value = new HashMap<>(UnitDone.of("ab12", 1).toOffset());
        value.put("v", 1.0);
        assertEquals(StopReason.IDENTITY, stopReason(() -> UnitDone.from(KEY, value)));
    }
}
