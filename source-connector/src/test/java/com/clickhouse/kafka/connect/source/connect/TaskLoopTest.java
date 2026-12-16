package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.DroppedRecordException;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import com.clickhouse.kafka.connect.source.model.UnitSource;
import com.clickhouse.kafka.connect.source.plan.TaskAssigner;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import dev.failsafe.Failsafe;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.junit.jupiter.api.Test;

class TaskLoopTest {

    private static final String TABLE = "shop.orders";

    private static final SourceConfig CONFIG =
            new SourceConfig(
                    Map.of(
                            "clickhouse.url", "http://localhost:8123",
                            "clickhouse.database", "shop",
                            "clickhouse.table", "orders",
                            "topic", "orders",
                            "coverage.timeout.ms", "5000"));

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final List<SourceRecord> committedLast = new ArrayList<>();
    private final List<ReadUnit> reads = new ArrayList<>();
    private long now = 1_000_000;

    private final Clock clock =
            new Clock() {
                @Override
                public ZoneId getZone() {
                    return ZoneId.of("UTC");
                }

                @Override
                public Clock withZone(ZoneId zone) {
                    return this;
                }

                @Override
                public Instant instant() {
                    return Instant.ofEpochMilli(now);
                }
            };

    private final TransactionContext transactions =
            new TransactionContext() {
                @Override
                public void commitTransaction() {
                    throw new AssertionError("only record-based commits");
                }

                @Override
                public void commitTransaction(SourceRecord record) {
                    committedLast.add(record);
                }

                @Override
                public void abortTransaction() {
                    throw new AssertionError("never abort");
                }

                @Override
                public void abortTransaction(SourceRecord record) {
                    throw new AssertionError("never abort");
                }
            };

    private static Plan plan(int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(PlanUnit.tile(i, KeyRange.all(), 10));
        }
        return Plan.of(
                "all",
                0,
                0,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    private static ReadResult rows(ReadUnit unit, int count) {
        List<ReadRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(
                    new ReadRow(
                            RowId.of("all", 1, rows.size() + 1000L * unit.hashCode() % 997),
                            "all_1_9_1",
                            List.of((long) i)));
        }
        return new ReadResult(rows, IntervalSet.empty());
    }

    private TaskLoop loop(Plan plan, Function<ReadUnit, ReadResult> source) {
        return loop(TaskAssigner.assign(List.of(plan), 1).get(0), source);
    }

    private static final SourceConfig INCREMENTAL = config("incremental");

    private static SourceConfig config(String mode) {
        Map<String, String> props = new HashMap<>(CONFIG.originalsStrings());
        props.put("mode", mode);
        return new SourceConfig(props);
    }

    private SourceConfig current = CONFIG;

    private TaskLoop loop(TaskAssignment assignment, Function<ReadUnit, ReadResult> source) {
        UnitSource reader =
                unit -> {
                    reads.add(unit);
                    return source.apply(unit);
                };
        RecordBuilder records =
                new RecordBuilder(
                        current, SHAPE, ConverterChain.builtIn(BuiltInConverters.of(current)));
        return new TaskLoop(
                current,
                assignment,
                reader,
                records,
                metadata,
                offsets,
                transactions,
                Failsafe.none(),
                clock,
                ms -> now += ms);
    }

    @Test
    void recordsCarryThePlanFirstThenPartialThenDone() throws InterruptedException {
        Plan plan = plan(1);
        String hash = StoredPlan.of(plan).hash();
        List<SourceRecord> batch = loop(plan, u -> rows(u, 3)).poll();
        assertEquals(3, batch.size());
        assertEquals(OffsetKeys.plan(TABLE, "all", 0, 0, hash), batch.get(0).sourcePartition());
        assertEquals(OffsetCodec.encode(StoredPlan.of(plan)), batch.get(0).sourceOffset());
        Map<String, Object> unitKey = OffsetKeys.unit(TABLE, "all", 0, 0, 0);
        assertEquals(unitKey, batch.get(1).sourcePartition());
        assertEquals(OffsetCodec.partial(), batch.get(1).sourceOffset());
        assertEquals(unitKey, batch.get(2).sourcePartition());
        assertEquals(OffsetCodec.encode(UnitProgress.done(hash, 3)), batch.get(2).sourceOffset());
        assertEquals(List.of(batch.get(2)), committedLast);
    }

    @Test
    void singleRecordTileCarriesItsPlanInline() throws InterruptedException {
        Plan plan = plan(1);
        StoredPlan stored = StoredPlan.of(plan);
        List<SourceRecord> batch = loop(plan, u -> rows(u, 1)).poll();
        assertEquals(1, batch.size());
        assertEquals(
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 1), stored),
                batch.get(0).sourceOffset());
    }

    @Test
    void zeroRowTileCommitsNothingAndCompletes() throws InterruptedException {
        TaskLoop loop = loop(plan(2), u -> rows(u, reads.size() == 1 ? 0 : 2));
        assertNull(loop.poll());
        assertTrue(committedLast.isEmpty());
        assertEquals(2, loop.poll().size());
        assertEquals(2, reads.size());
        assertNull(loop.poll());
        assertEquals(2, reads.size(), "nothing left to read");
    }

    @Test
    void doneTilesAreSkippedAfterRestart() throws InterruptedException {
        Plan plan = plan(2);
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(plan).hash(), 2)));
        TaskLoop loop = loop(plan, u -> rows(u, 2));
        assertEquals(OffsetKeys.unit(TABLE, "all", 0, 0, 1), loop.poll().get(1).sourcePartition());
        assertNull(loop.poll());
        assertEquals(1, reads.size());
    }

    @Test
    void stalePlanEmitsNothing() throws InterruptedException {
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(plan(3)).hash(), 2)));
        TaskLoop loop = loop(plan(2), u -> rows(u, 2));
        assertNull(loop.poll());
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    @Test
    void coverageIsRetriedThenStops() {
        TaskLoop loop = loop(plan(1), u -> new ReadResult(List.of(), IntervalSet.parse("3-4")));
        IncompleteReadException e = assertThrows(IncompleteReadException.class, loop::poll);
        assertTrue(e.getMessage().contains("3-4"), e.getMessage());
        assertEquals(6, reads.size(), "one read, then one a second until the 5 s timeout");
    }

    @Test
    void coverageThatCompletesOnARetryIsUsed() throws InterruptedException {
        TaskLoop loop =
                loop(
                        plan(1),
                        u ->
                                reads.size() < 3
                                        ? new ReadResult(List.of(), IntervalSet.parse("3"))
                                        : rows(u, 2));
        assertEquals(2, loop.poll().size());
        assertEquals(3, reads.size());
    }

    @Test
    void failedBuildPromotesNothing() throws InterruptedException {
        TaskLoop loop =
                loop(
                        plan(1),
                        u ->
                                reads.size() == 1
                                        ? new ReadResult(
                                                List.of(
                                                        new ReadRow(
                                                                RowId.of("all", 1, 0),
                                                                "all_1_9_1",
                                                                List.of("not a number"))),
                                                IntervalSet.empty())
                                        : rows(u, 2));
        assertThrows(DataException.class, loop::poll);
        assertTrue(committedLast.isEmpty());
        assertEquals(2, loop.poll().size(), "the same tile is read again");
        assertEquals(2, reads.size());
    }

    @Test
    void droppedRecordStopsTheTask() throws InterruptedException {
        TaskLoop loop = loop(plan(2), u -> rows(u, 2));
        List<SourceRecord> batch = loop.poll();
        loop.dropped(batch.get(0));
        assertThrows(DroppedRecordException.class, loop::poll);
    }

    @Test
    void committedOffsetsHoldOnePlanCopyPlusConstantPerUnit() throws InterruptedException {
        Plan plan = plan(800);
        TaskLoop loop = loop(plan, u -> rows(u, 3));
        Map<Map<String, ?>, Map<String, ?>> latest = new HashMap<>();
        List<SourceRecord> batch;
        while ((batch = loop.poll()) != null) {
            for (SourceRecord record : batch) {
                latest.put(record.sourcePartition(), record.sourceOffset());
            }
        }
        long bytes = 0;
        for (Map<String, ?> value : latest.values()) {
            bytes += OffsetCodec.serializedBytes(value);
        }
        assertEquals(801, latest.size(), "one plan entry and one entry per unit");
        assertTrue(
                bytes <= OffsetCodec.planEntryBytes(plan) + 800 * 200,
                bytes + " bytes for 800 units");
    }

    private static Plan indexed(int index, long rows, String lower) {
        return Plan.of(
                "all",
                0,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "UInt64")),
                List.of(PlanUnit.tile(0, KeyRange.between(List.of(lower), false, List.of()), rows)),
                Map.of());
    }

    @Test
    void aCommittedPlanIndexThisTaskDoesntHoldStillMakesItStale() throws InterruptedException {
        Plan first = indexed(0, 10, "1");
        Plan second = indexed(1, 5, "2");
        TaskAssignment holdsOnlyTheFirst = TaskAssigner.assign(List.of(first, second), 2).get(0);
        assertEquals(List.of(first), holdsOnlyTheFirst.plans());
        // another generation committed plan 1 under a different plan
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 1, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(indexed(1, 5, "3")).hash(), 2)));
        TaskLoop loop = loop(holdsOnlyTheFirst, u -> rows(u, 2));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    private static Part part(long min, long max, int level) {
        return new Part("all_" + min + "_" + max + "_" + level, "all", min, max, level, 2, "h");
    }

    private static TaskAssignment slotsOnly() {
        return TaskAssigner.assign(List.of(), 1, true).get(0);
    }

    @Test
    void slotRecordsCarryPartialThenTheSlotValue() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        List<SourceRecord> batch = loop(slotsOnly(), u -> rows(u, 2)).poll();
        Map<String, Object> slotKey = OffsetKeys.slot(TABLE, "all", Slots.slotOf(40));
        assertEquals(slotKey, batch.get(0).sourcePartition());
        assertEquals(OffsetCodec.partial(), batch.get(0).sourceOffset());
        assertEquals(slotKey, batch.get(1).sourcePartition());
        assertEquals(
                OffsetCodec.encode(
                        SlotProgress.empty("all", Slots.slotOf(40))
                                .withBlock(40, IntervalSet.empty())),
                batch.get(1).sourceOffset());
        assertEquals(List.of(batch.get(1)), committedLast);
    }

    @Test
    void freshPartsComeBeforeTilesAndMergedAwayAfter() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(41, 41, 1));
        Plan plan = plan(1);
        TaskLoop loop = loop(TaskAssigner.assign(List.of(plan), 1, true).get(0), u -> rows(u, 2));
        loop.poll();
        loop.poll();
        loop.poll();
        assertEquals(
                List.of(ReadUnit.Kind.FRESH_PART, ReadUnit.Kind.TILE, ReadUnit.Kind.HOLDING_PART),
                reads.stream().map(ReadUnit::kind).collect(java.util.stream.Collectors.toList()));
    }

    @Test
    void failedPollKeepsBlocksUndelivered() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u ->
                                reads.size() == 1
                                        ? new ReadResult(
                                                List.of(
                                                        new ReadRow(
                                                                RowId.of("all", 40, 0),
                                                                "all_40_40_0",
                                                                List.of("not a number"))),
                                                IntervalSet.empty())
                                        : rows(u, 2));
        assertThrows(DataException.class, loop::poll);
        assertEquals(2, loop.poll().size(), "the same block is read again");
        assertEquals(List.of("all_40_40_0", "all_40_40_0"), parts(reads));
    }

    @Test
    void aFreshPartMergedBeforeItsReadIsReadFromItsHoldingPart() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            if (u.kind() == ReadUnit.Kind.FRESH_PART) {
                                // merged between the scan and the read
                                metadata.parts.clear();
                                metadata.parts.add(part(40, 40, 1));
                                return new ReadResult(List.of(), IntervalSet.of(40));
                            }
                            return rows(u, 2);
                        });
        assertNull(loop.poll(), "nothing is sent for the part that went away");
        assertTrue(committedLast.isEmpty());
        assertEquals(2, loop.poll().size());
        assertEquals(List.of("all_40_40_0", "all_40_40_1"), parts(reads));
        assertEquals(ReadUnit.Kind.HOLDING_PART, reads.get(1).kind());
    }

    @Test
    void aPartReadByNameThatStaysMissingNeverStopsTheTask() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(slotsOnly(), u -> new ReadResult(List.of(), IntervalSet.of(40)));
        for (int poll = 0; poll < 10; poll++) {
            assertNull(loop.poll());
        }
        assertTrue(now > 1_000_000 + 5_000, "past the coverage timeout");
        assertTrue(committedLast.isEmpty());
        assertTrue(reads.stream().allMatch(u -> u.kind() == ReadUnit.Kind.FRESH_PART));
    }

    private void slotDelivered(long block) {
        int slot = Slots.slotOf(block);
        offsets.commit(
                OffsetKeys.slot(TABLE, "all", slot),
                OffsetCodec.encode(
                        SlotProgress.empty("all", slot).withBlock(block, IntervalSet.empty())));
    }

    // the connector planned block 5 into a tile while a slot of the last generation delivered it
    @Test
    void aClosedSetOverlappingADeliveredSetIsStale() throws InterruptedException {
        slotDelivered(5);
        metadata.parts.add(part(40, 40, 0));
        Plan plan = plan(1);
        for (TaskAssignment task : TaskAssigner.assign(List.of(plan), 2, true)) {
            TaskLoop loop = loop(task, u -> rows(u, 2));
            assertNull(loop.poll());
            assertNull(loop.poll());
        }
        assertTrue(reads.isEmpty(), "neither the tile nor the slots read anything");
    }

    @Test
    void aClosedSetOverlappingADeliveredSetOfACommittedSweepStops() {
        slotDelivered(5);
        Plan plan = plan(2);
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(plan).hash(), 2)));
        TaskLoop loop = loop(TaskAssigner.assign(List.of(plan), 1, true).get(0), u -> rows(u, 2));
        IdentityConflictException e = assertThrows(IdentityConflictException.class, loop::poll);
        assertTrue(e.getMessage().contains("5"), e.getMessage());
        assertTrue(reads.isEmpty());
    }

    @Test
    void zeroRowBlockCommitsNothing() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 0));
        assertNull(loop.poll());
        assertTrue(committedLast.isEmpty());
        now += 10_000;
        assertNull(loop.poll());
        assertEquals(1, reads.size(), "delivered in memory, not read again");
    }

    private static List<String> parts(List<ReadUnit> units) {
        return units.stream()
                .map(u -> u.part().orElseThrow())
                .collect(java.util.stream.Collectors.toList());
    }

    private TaskAssignment incrementalTask(int task, int tasks) {
        current = INCREMENTAL;
        return TaskAssigner.assign(List.of(), tasks, true).get(task);
    }

    @Test
    void incrementalEmitsNothingBeforeTheStartEntry() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(incrementalTask(1, 2), u -> rows(u, 2));
        assertNull(loop.poll());
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    @Test
    void taskZeroRecordsTheStartSetFirstAndSkipsIt() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(incrementalTask(0, 1), u -> rows(u, 2));
        List<SourceRecord> first = loop.poll();
        assertEquals(1, first.size());
        SourceRecord control = first.get(0);
        assertEquals("orders.control", control.topic());
        assertEquals(OffsetKeys.start(TABLE), control.sourcePartition());
        StartSet start = OffsetCodec.decodeStart(control.sourcePartition(), control.sourceOffset());
        assertEquals(IntervalSet.of(40), start.blocks("all"));
        assertEquals(List.of(control), committedLast);
        assertNull(loop.poll(), "nothing until the entry is committed");
        offsets.commit(OffsetKeys.start(TABLE), OffsetCodec.encode(start));
        metadata.parts.add(part(41, 41, 0));
        now += 10_000;
        List<SourceRecord> batch = loop.poll();
        assertEquals(2, batch.size());
        assertEquals(List.of("all_41_41_0"), parts(reads), "block 40 was there at the start");
    }

    @Test
    void B10EmptyStartSetDeliversLaterInserts() throws InterruptedException {
        // the table was empty at the first start, then a restart: the empty start set is recorded
        offsets.commit(OffsetKeys.start(TABLE), OffsetCodec.encode(StartSet.of(Map.of())));
        metadata.parts.add(part(41, 41, 0));
        TaskLoop loop = loop(incrementalTask(0, 1), u -> rows(u, 2));
        assertEquals(2, loop.poll().size());
        assertEquals(List.of("all_41_41_0"), parts(reads));
    }
}
