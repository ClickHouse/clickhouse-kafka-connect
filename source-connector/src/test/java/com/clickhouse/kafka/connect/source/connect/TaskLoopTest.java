package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.GuardTimings;
import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StartSet;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.connect.planning.PlanningAccess;
import com.clickhouse.kafka.connect.source.connect.planning.TaskConfigs;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.AttachedPartException;
import com.clickhouse.kafka.connect.source.error.DroppedRecordException;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.error.ReusedBlockNumberException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.port.RecordedEvents;
import com.clickhouse.kafka.connect.source.model.port.UnitSource;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.util.ReaderPool;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.junit.jupiter.api.AfterEach;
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
                            "coverage.timeout.ms", "5000",
                            // one reader, so the fakes see one read at a time
                            "reader.threads", "1"));

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeHistory history = new FakeHistory();
    private String serverVersion = "26.8.1.1";
    private final List<SourceRecord> committedLast = new ArrayList<>();
    private final List<ReadUnit> reads = Collections.synchronizedList(new ArrayList<>());
    private final List<TaskLoop> loops = new ArrayList<>();
    private final RecordedEvents events = new RecordedEvents();
    private volatile long now = 1_000_000;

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
        return loop(Assignments.of(List.of(plan), 1).get(0), source);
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
        TaskLoop loop =
                new TaskLoop(
                        current,
                        assignment,
                        reader,
                        records,
                        metadata,
                        offsets,
                        RuntimeGuards.of(
                                current,
                                Validators.builtIn(),
                                metadata,
                                history,
                                metadata.info(),
                                serverVersion,
                                Retries.none(),
                                clock),
                        transactions,
                        Retries.none(),
                        clock,
                        this::advance,
                        events);
        loops.add(loop);
        return loop;
    }

    // the sleeper: reader threads wait out coverage retries through it
    private synchronized void advance(long ms) {
        now += ms;
    }

    @AfterEach
    void stopLoops() {
        loops.forEach(TaskLoop::stop);
    }

    @Test
    void aTileIsReportedReadByKindThenSentThenDone() throws InterruptedException {
        Plan plan = plan(2);
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(plan).hash(), 2)));
        loop(plan, u -> rows(u, 3)).poll();
        assertEquals(
                List.of("tiles 2 1", "unitRead SNAPSHOT_TILE 3", "sent 3 3", "tileDone"),
                events.lines());
    }

    @Test
    void aStaleConfigIsReported() throws InterruptedException {
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(plan(3)).hash(), 2)));
        loop(plan(2), u -> rows(u, 2)).poll();
        assertEquals(List.of("stale"), events.of("stale"));
        assertEquals(List.of(), events.of("sent"));
    }

    @Test
    void eachScanReportsThePartitionsUndeliveredBlocksInTheTasksSlots()
            throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(41, 41, 0));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 2));
        loop.poll();
        assertEquals(List.of("backlog all 2 40"), events.of("backlog"));
        assertEquals(List.of("unitRead INCREMENTAL_FRESH 2"), events.of("unitRead"));
        loop.poll();
        now += 10_000;
        loop.poll();
        assertEquals(List.of("backlog all 2 40", "backlog all 0 -1"), events.of("backlog"));
    }

    @Test
    void theStartRecordIsSentAsOneRecordWithoutRows() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        loop(incrementalTask(0, 1), u -> rows(u, 2)).poll();
        assertEquals(List.of("sent 0 1"), events.of("sent"));
    }

    @Test
    void aTableThatLostItsEligibilityStopsTheTask() throws InterruptedException {
        TaskLoop loop = loop(plan(2), unit -> rows(unit, 3));
        assertNotNull(loop.poll());
        now += GuardTimings.MIN_INTERVAL_MS;
        metadata.settings.put("enable_block_number_column", "0");
        IneligibleTableException stop = assertThrows(IneligibleTableException.class, loop::poll);
        assertTrue(stop.getMessage().startsWith("[SETTINGS] the table isn't eligible"));
        assertEquals(1, committedLast.size(), "nothing sent after the setting went off");
    }

    @Test
    void theRunningChecksRunAtMostOncePerInterval() throws InterruptedException {
        TaskLoop loop = loop(plan(3), unit -> rows(unit, 3));
        loop.poll();
        loop.poll();
        assertEquals(1, metadata.eligibilityReads);
        now += GuardTimings.MIN_INTERVAL_MS;
        loop.poll();
        assertEquals(2, metadata.eligibilityReads);
    }

    @Test
    void anAttachBelowTheSafeVersionStopsTheTask() throws InterruptedException {
        serverVersion = "25.8.3.1";
        TaskLoop loop = loop(plan(2), unit -> rows(unit, 3));
        assertNotNull(loop.poll());
        now += GuardTimings.MIN_INTERVAL_MS;
        history.partEvents.add(new PartEvent("all_10_10_1", PartEvent.Type.NEW_PART, 3));
        AttachedPartException stop = assertThrows(AttachedPartException.class, loop::poll);
        assertTrue(stop.getMessage().contains("all_10_10_1"), stop.getMessage());
    }

    @Test
    void theFirstCycleReadsTenMinutesBackAndLaterOnesToTheLastPlusAMinute()
            throws InterruptedException {
        TaskLoop loop = loop(plan(3), unit -> rows(unit, 3));
        loop.poll();
        now += 7_000;
        loop.poll();
        assertEquals(List.of(600L, 67L), history.lookbacks);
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
        TaskAssignment holdsOnlyTheFirst = Assignments.of(List.of(first, second), 2).get(0);
        assertEquals(List.of(first), holdsOnlyTheFirst.plans());
        // another generation committed plan 1 under a different plan
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 1, 0),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(indexed(1, 5, "3")).hash(), 2)));
        TaskLoop loop = loop(holdsOnlyTheFirst, u -> rows(u, 2));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    // a sweep of two plans, the first unit larger: one task holds both, largest first
    private static final Plan FIRST = indexed(0, 10, "1");
    private static final Plan SECOND = indexed(1, 5, "2");

    private void commitSweepWhole(Plan... plans) {
        List<StoredPlan> stored = new ArrayList<>();
        for (Plan plan : plans) {
            StoredPlan entry = StoredPlan.of(plan);
            stored.add(entry);
            offsets.commit(
                    OffsetKeys.plan(TABLE, "all", 0, plan.index(), entry.hash()),
                    OffsetCodec.encode(entry));
        }
        offsets.commit(OffsetKeys.sweep(TABLE, "all", 0), OffsetCodec.encodeSweep(stored));
    }

    @Test
    void firstTileOfAMultiPlanSweepCarriesEveryPlanAndTheSweepEntry() throws InterruptedException {
        TaskLoop loop = loop(Assignments.of(List.of(FIRST, SECOND), 1).get(0), u -> rows(u, 5));
        List<SourceRecord> batch = loop.poll();
        StoredPlan first = StoredPlan.of(FIRST);
        StoredPlan second = StoredPlan.of(SECOND);
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 0, 0, first.hash()), batch.get(0).sourcePartition());
        assertEquals(OffsetCodec.encode(first), batch.get(0).sourceOffset());
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 0, 1, second.hash()), batch.get(1).sourcePartition());
        assertEquals(OffsetCodec.encode(second), batch.get(1).sourceOffset());
        assertEquals(OffsetKeys.sweep(TABLE, "all", 0), batch.get(2).sourcePartition());
        assertEquals(OffsetCodec.encodeSweep(List.of(first, second)), batch.get(2).sourceOffset());
        assertEquals(OffsetKeys.unit(TABLE, "all", 0, 0, 0), batch.get(3).sourcePartition());
        assertEquals(OffsetCodec.partial(), batch.get(3).sourceOffset());
        assertEquals(
                OffsetCodec.encode(UnitProgress.done(first.hash(), 5)),
                batch.get(4).sourceOffset());
    }

    private static Plan round(int sweep, int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(PlanUnit.tile(i, KeyRange.all(), 10 - i));
        }
        return Plan.of(
                "all",
                sweep,
                0,
                IntervalSet.parse("20-29"),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    // a round of one plan is named by its sweep entry too, so it's found by probing one key
    @Test
    void firstTileOfARoundCarriesItsPlanAndTheSweepEntry() throws InterruptedException {
        Plan round = round(3, 2);
        StoredPlan stored = StoredPlan.of(round);
        TaskLoop loop = loop(Assignments.of(List.of(round), 1).get(0), u -> rows(u, 4));
        List<SourceRecord> batch = loop.poll();
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 3, 0, stored.hash()), batch.get(0).sourcePartition());
        assertEquals(OffsetKeys.sweep(TABLE, "all", 3), batch.get(1).sourcePartition());
        assertEquals(OffsetCodec.encodeSweep(List.of(stored)), batch.get(1).sourceOffset());
        assertEquals(OffsetKeys.unit(TABLE, "all", 3, 0, 0), batch.get(3).sourcePartition());
        List<SourceRecord> later = loop.poll();
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 3, 0, stored.hash()), later.get(0).sourcePartition());
        assertEquals(OffsetKeys.unit(TABLE, "all", 3, 0, 1), later.get(1).sourcePartition());
    }

    @Test
    void aRoundTileOfTwoRowsWaitsUntilItsSweepEntryIsCommitted() throws InterruptedException {
        Plan round = round(1, 1);
        TaskLoop loop = loop(Assignments.of(List.of(round), 1).get(0), u -> rows(u, 2));
        assertNull(loop.poll());
        assertTrue(committedLast.isEmpty());
        StoredPlan stored = StoredPlan.of(round);
        offsets.commit(
                OffsetKeys.plan(TABLE, "all", 1, 0, stored.hash()), OffsetCodec.encode(stored));
        offsets.commit(OffsetKeys.sweep(TABLE, "all", 1), OffsetCodec.encodeSweep(List.of(stored)));
        assertEquals(2, loop.poll().size());
    }

    // a hinted read misses a part merged meanwhile; the next attempt names the part there now
    @Test
    void aRoundTileIncompleteAfterAMergeIsReadAgainFromTheNewPart() throws InterruptedException {
        metadata.parts.add(part(20, 24, 1));
        metadata.parts.add(part(25, 29, 1));
        Plan round = round(1, 1);
        TaskLoop loop =
                loop(
                        Assignments.of(List.of(round), 1).get(0),
                        u -> {
                            if (reads.size() == 1) {
                                metadata.parts.clear();
                                metadata.parts.add(part(20, 29, 2));
                                return new ReadResult(List.of(), IntervalSet.parse("20-29"));
                            }
                            return rows(u, 4);
                        });
        assertEquals(4, loop.poll().size());
        assertEquals(List.of("all_20_24_1", "all_25_29_1"), reads.get(0).hintedParts());
        assertEquals(List.of("all_20_29_2"), reads.get(1).hintedParts());
    }

    @Test
    void laterTilesOfTheSweepCarryOnlyTheirPlan() throws InterruptedException {
        TaskLoop loop = loop(Assignments.of(List.of(FIRST, SECOND), 1).get(0), u -> rows(u, 5));
        loop.poll();
        List<SourceRecord> batch = loop.poll();
        String second = StoredPlan.of(SECOND).hash();
        assertEquals(OffsetKeys.plan(TABLE, "all", 0, 1, second), batch.get(0).sourcePartition());
        for (SourceRecord record : batch.subList(1, 5)) {
            assertEquals(OffsetKeys.unit(TABLE, "all", 0, 1, 0), record.sourcePartition());
        }
    }

    @Test
    void aSweepCommittedWholeBeforeIsNotCarriedAgain() throws InterruptedException {
        commitSweepWhole(FIRST, SECOND);
        TaskLoop loop = loop(Assignments.of(List.of(FIRST, SECOND), 1).get(0), u -> rows(u, 2));
        List<SourceRecord> batch = loop.poll();
        assertEquals(2, batch.size());
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 0, 0, StoredPlan.of(FIRST).hash()),
                batch.get(0).sourcePartition());
    }

    // three records can't carry two plans, the sweep entry and the unit's own value
    @Test
    void aTileTooSmallToCarryGoesAfterTheOthersAndWaitsForTheSweep() throws InterruptedException {
        Plan big = indexed(0, 10, "1");
        Plan small = indexed(1, 50, "2");
        TaskLoop loop =
                loop(
                        Assignments.of(List.of(big, small), 1).get(0),
                        u -> rows(u, reads.size() == 1 ? 3 : 5));
        assertNull(loop.poll(), "the larger estimate came first but read 3 rows");
        assertTrue(committedLast.isEmpty());
        List<SourceRecord> carrier = loop.poll();
        assertEquals(OffsetKeys.sweep(TABLE, "all", 0), carrier.get(2).sourcePartition());
        assertEquals(OffsetKeys.unit(TABLE, "all", 0, 0, 0), carrier.get(4).sourcePartition());
        assertEquals(5, loop.poll().size(), "read again after the sweep was carried");
        assertEquals(3, reads.size());
    }

    @Test
    void aPostponedTileDoesntDelayTheTilesStillToRead() throws InterruptedException {
        Plan big = indexed(0, 10, "1");
        Plan small = indexed(1, 50, "2");
        TaskLoop loop =
                loop(
                        Assignments.of(List.of(big, small), 1).get(0),
                        u -> rows(u, reads.size() == 1 ? 3 : 5));
        long before = now;
        assertNull(loop.poll());
        assertEquals(before, now, "the other tile is read at once");
        assertEquals(5, loop.poll().size());
    }

    @Test
    void onlyPostponedTilesLeftWaitAPollIntervalEachRound() throws InterruptedException {
        TaskAssignment holdsOnlyTheSecond = Assignments.of(List.of(FIRST, SECOND), 2).get(1);
        TaskLoop loop = loop(holdsOnlyTheSecond, u -> rows(u, 2));
        long before = now;
        assertNull(loop.poll());
        assertEquals(before + CONFIG.pollIntervalMs(), now);
        assertNull(loop.poll());
        assertEquals(before + 2 * CONFIG.pollIntervalMs(), now);
    }

    @Test
    void aTileTooSmallToCarryIsSentOnceAnotherTaskCommittedTheSweep() throws InterruptedException {
        TaskAssignment holdsOnlyTheSecond = Assignments.of(List.of(FIRST, SECOND), 2).get(1);
        TaskLoop loop = loop(holdsOnlyTheSecond, u -> rows(u, 2));
        assertNull(loop.poll());
        assertNull(loop.poll());
        assertTrue(committedLast.isEmpty());
        commitSweepWhole(FIRST, SECOND);
        List<SourceRecord> batch = loop.poll();
        assertEquals(2, batch.size());
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 0, 1, StoredPlan.of(SECOND).hash()),
                batch.get(0).sourcePartition());
    }

    private static Plan tiles(int index, int units) {
        List<PlanUnit> list = new ArrayList<>();
        for (int i = 0; i < units; i++) {
            list.add(
                    PlanUnit.tile(
                            i, KeyRange.between(List.of(index + "" + i), false, List.of()), 10));
        }
        return Plan.of(
                "all",
                0,
                index,
                IntervalSet.parse("1-9"),
                List.of(List.of("id", "UInt64")),
                list,
                Map.of());
    }

    // only the task that carries a sweep holds all its plans; the others wait for it
    @Test
    void aTaskThatDoesntCarryItsSweepWaitsForTheOneThatDoes() throws InterruptedException {
        Plan first = tiles(0, 10);
        Plan second = tiles(1, 10);
        List<TaskAssignment> tasks = Assignments.of(List.of(first, second), 2);
        TaskAssignment other =
                tasks.stream().filter(t -> !t.plans().contains(first)).findFirst().orElseThrow();
        TaskLoop loop = loop(other, u -> rows(u, 5));
        assertNull(loop.poll());
        assertTrue(committedLast.isEmpty());
        commitSweepWhole(first, second);
        List<SourceRecord> batch = loop.poll();
        assertEquals(5, batch.size());
        assertEquals(
                OffsetKeys.plan(TABLE, "all", 0, 1, StoredPlan.of(second).hash()),
                batch.get(0).sourcePartition());
    }

    @Test
    void aCommittedPlanThisTaskKnowsOnlyByItsHashStillMakesItStale() throws InterruptedException {
        Plan first = tiles(0, 10);
        Plan second = tiles(1, 10);
        TaskAssignment other = Assignments.of(List.of(first, second), 2).get(1);
        assertEquals(List.of(second), other.heldPlans());
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 3),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(tiles(0, 9)).hash(), 2)));
        TaskLoop loop = loop(other, u -> rows(u, 5));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    // the carrier already committed a unit of plan 0; a slot then delivered a block of the sweep
    @Test
    void aClosedSetOverlapStopsWhenAPlanThisTaskDoesntHoldHasCommittedUnits() {
        Plan first = tiles(0, 10);
        Plan second = tiles(1, 10);
        TaskAssignment other = Assignments.of(List.of(first, second), 2, true).get(1);
        assertEquals(List.of(second), other.heldPlans());
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 3),
                OffsetCodec.encode(UnitProgress.done(StoredPlan.of(first).hash(), 2)));
        slotDelivered(5);
        TaskLoop loop = loop(other, u -> rows(u, 5));
        assertThrows(IdentityConflictException.class, loop::poll);
        assertTrue(reads.isEmpty());
    }

    @Test
    void aCommittedSweepEntryThatDiffersIsStale() throws InterruptedException {
        commitSweepWhole(FIRST, indexed(1, 5, "3"));
        TaskLoop loop = loop(Assignments.of(List.of(FIRST, SECOND), 1).get(0), u -> rows(u, 5));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    private static Part part(long min, long max, int level) {
        return new Part("all_" + min + "_" + max + "_" + level, "all", min, max, level, 2, "h");
    }

    private static TaskAssignment slotsOnly() {
        return Assignments.of(List.of(), 1, true).get(0);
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
                                .withBlock(40, IntervalSet.empty())
                                .withFingerprint(part(40, 40, 0), metadata.parts)),
                batch.get(1).sourceOffset());
        assertEquals(List.of(batch.get(1)), committedLast);
    }

    @Test
    void aBlockNumberGivenOutAgainAfterItsPartWasLostStopsTheTask() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 2));
        assertNotNull(loop.poll());
        // the part is lost and the next insert gets block 40 again, with other rows
        metadata.parts.set(0, new Part("all_40_40_0", "all", 40, 40, 0, 2, "other"));
        now += GuardTimings.MIN_INTERVAL_MS;
        ReusedBlockNumberException stop =
                assertThrows(ReusedBlockNumberException.class, loop::poll);
        assertTrue(stop.getMessage().contains("block 40"), stop.getMessage());
    }

    @Test
    void aReusedNumberMergedBeforeTheNextCheckStillStopsTheTask() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(1, 1, 1));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 2));
        loop.poll();
        loop.poll();
        // a cycle sees block 40's part gone while the partition has others
        metadata.parts.remove(0);
        now += GuardTimings.MIN_INTERVAL_MS;
        assertNull(loop.poll());
        // then block 40 is given out again and merged before the next cycle
        metadata.parts.add(part(1, 41, 2));
        metadata.blockRows.put("all/40", 2L);
        now += GuardTimings.MIN_INTERVAL_MS;
        assertThrows(ReusedBlockNumberException.class, loop::poll);
    }

    @Test
    void aMergeAcrossADroppedBlockIsNotAReuse() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(1, 1, 1));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 2));
        loop.poll();
        loop.poll();
        metadata.parts.remove(0);
        now += GuardTimings.MIN_INTERVAL_MS;
        loop.poll();
        // a merge's range spans the dropped block 40, which holds no rows
        metadata.parts.add(part(1, 41, 2));
        now += GuardTimings.MIN_INTERVAL_MS;
        assertDoesNotThrow(loop::poll);
    }

    @Test
    void aPartReadBeforeAServerRestartCreatedAgainStopsTheTask() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 2));
        loop.poll();
        now += GuardTimings.MIN_INTERVAL_MS;
        loop.poll();
        // the server restarts: an insert creates all_40_40_0 again, and a merge takes it
        history.uptime = 20;
        history.partEvents.add(new PartEvent("all_40_40_0", PartEvent.Type.NEW_PART, 2, 5));
        metadata.parts.set(0, part(40, 41, 1));
        now += GuardTimings.MIN_INTERVAL_MS;
        assertThrows(ReusedBlockNumberException.class, loop::poll);
    }

    @Test
    void slotsOfAReplicatedTableKeepNoFingerprints() throws InterruptedException {
        metadata.recreate("ReplicatedMergeTree", FakeMetadata.UUID);
        metadata.parts.add(part(40, 40, 0));
        List<SourceRecord> batch = loop(slotsOnly(), u -> rows(u, 2)).poll();
        assertEquals("{}", batch.get(1).sourceOffset().get("fp"));
    }

    // G-E review: a round tile of one row can't carry its plan entry, sweep entry and unit; while
    // it waits, the merged-away units behind it (priority 3) are still picked and sent
    @Test
    void aPostponedTileDoesntStarveTheMergedAwayUnitsBehindIt() throws InterruptedException {
        metadata.parts.add(part(41, 41, 1));
        Plan round = round(1, 1);
        TaskLoop loop =
                loop(
                        Assignments.of(List.of(round), 1, true).get(0),
                        u -> rows(u, u.kind() == ReadUnit.Kind.HOLDING_PART ? 2 : 1));
        List<SourceRecord> sent = new ArrayList<>();
        for (int poll = 0; poll < 4; poll++) {
            List<SourceRecord> batch = loop.poll();
            if (batch != null) {
                sent.addAll(batch);
            }
        }
        assertEquals(2, sent.size(), "the merged-away block 41 is sent");
        assertTrue(reads.stream().anyMatch(u -> u.kind() == ReadUnit.Kind.HOLDING_PART));
        assertEquals(
                1,
                reads.stream().filter(u -> u.kind() == ReadUnit.Kind.HINTED_TILE).count(),
                "the tile isn't read again before its sweep is committed");
    }

    // once another task commits the sweep, the waiting tile is read again and sent
    @Test
    void aPostponedTileIsReadAgainOnceItsSweepIsCommitted() throws InterruptedException {
        Plan round = round(1, 1);
        TaskLoop loop = loop(Assignments.of(List.of(round), 1).get(0), u -> rows(u, 1));
        assertNull(loop.poll());
        assertNull(loop.poll());
        assertEquals(1, reads.size(), "nothing to gain from reading it again yet");
        StoredPlan stored = StoredPlan.of(round);
        offsets.commit(
                OffsetKeys.plan(TABLE, "all", 1, 0, stored.hash()), OffsetCodec.encode(stored));
        offsets.commit(OffsetKeys.sweep(TABLE, "all", 1), OffsetCodec.encodeSweep(List.of(stored)));
        now += CONFIG.pollIntervalMs();
        assertEquals(1, loop.poll().size());
        assertEquals(2, reads.size());
    }

    @Test
    void freshPartsComeBeforeTilesAndMergedAwayAfter() throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(41, 41, 1));
        Plan plan = plan(1);
        TaskLoop loop = loop(Assignments.of(List.of(plan), 1, true).get(0), u -> rows(u, 2));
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
        for (TaskAssignment task : Assignments.of(List.of(plan), 2, true)) {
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
        TaskLoop loop = loop(Assignments.of(List.of(plan), 1, true).get(0), u -> rows(u, 2));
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

    // B4 (the G2 K5 run): the connector re-planned a partition from offsets read while the old
    // generation still committed its own plan of it
    @Test
    void staleConfigEmitsNothingAfterFencing() throws InterruptedException {
        Map<String, String> props = new HashMap<>(CONFIG.originalsStrings());
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        metadata.parts.add(part(1, 1, 0));
        metadata.marks.add(new Mark("all_1_1_0", 2, java.util.Optional.of(List.of("1"))));
        ConnectorParts connector =
                ConnectorParts.of(new SourceConfig(props), metadata, offsets, () -> {});
        Plan old =
                Plan.of(
                        "all",
                        0,
                        0,
                        IntervalSet.of(1),
                        List.of(List.of("id", "UInt64")),
                        List.of(
                                PlanUnit.tile(
                                        0, KeyRange.between(List.of(), false, List.of("5")), 1),
                                PlanUnit.tile(
                                        1, KeyRange.between(List.of("5"), false, List.of()), 1)),
                        Map.of("all_1_1_0", "h"));
        // the connector reads no progress and plans again
        TaskAssignment replanned = TaskConfigs.decode(connector.taskConfigs(props, 1).get(0));
        // before fencing, the old generation commits a unit of its plan
        StoredPlan stored = StoredPlan.of(old);
        offsets.commit(
                OffsetKeys.plan(TABLE, "all", 0, 0, stored.hash()), OffsetCodec.encode(stored));
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 1)));
        // after fencing: the new generation sends nothing
        TaskLoop stale = loop(replanned, u -> rows(u, 2));
        assertNull(stale.poll());
        assertNull(stale.poll());
        assertTrue(reads.isEmpty());
        // the connector adopts the committed plan; the next generation sends the rest of it
        assertTrue(PlanningAccess.reason(connector.planStatus()).isPresent());
        TaskAssignment adopted = TaskConfigs.decode(connector.taskConfigs(props, 1).get(0));
        assertEquals(List.of(old), adopted.heldPlans());
        List<SourceRecord> batch = loop(adopted, u -> rows(u, 2)).poll();
        assertEquals(OffsetKeys.unit(TABLE, "all", 0, 0, 1), batch.get(1).sourcePartition());
        assertEquals(1, reads.size());
    }

    // a slot task whose config holds no plan of a partition that has a committed sweep
    @Test
    void committedSweepMissingFromConfigIsStale() throws InterruptedException {
        Plan other = plan(1);
        offsets.commit(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                OffsetCodec.encode(
                        UnitProgress.done(StoredPlan.of(other).hash(), 2), StoredPlan.of(other)));
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(Assignments.of(List.of(), 1, true).get(0), u -> rows(u, 2));
        assertNull(loop.poll());
        assertNull(loop.poll());
        assertTrue(reads.isEmpty(), "block 40 may lie in that sweep's closed set");
    }

    // Connect's reader answers every key it's asked for, null when nothing is committed
    private void commitRoundEntry(Plan round) {
        StoredPlan stored = StoredPlan.of(round);
        offsets.commit(
                OffsetKeys.plan(TABLE, round.partition(), round.sweep(), 0, stored.hash()),
                OffsetCodec.encode(stored));
        offsets.commit(
                OffsetKeys.sweep(TABLE, round.partition(), round.sweep()),
                OffsetCodec.encodeSweep(List.of(stored)));
    }

    // committed by the old generation after the connector read the offsets: a slot would send
    // its blocks again
    @Test
    void aCommittedRoundMissingFromTheGenerationIsStale() throws InterruptedException {
        commitRoundEntry(round(5, 1));
        metadata.parts.add(part(20, 29, 1));
        TaskLoop loop = loop(Assignments.of(List.of(), 1, true).get(0), u -> rows(u, 2));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty(), "blocks 20-29 are that round's");
    }

    @Test
    void aTileOnlyTaskIsStaleOnAnUnknownRoundToo() throws InterruptedException {
        current = config("snapshot_then_incremental");
        commitRoundEntry(round(5, 1));
        metadata.parts.add(part(20, 29, 1));
        List<TaskAssignment> tasks = Assignments.of(List.of(plan(17)), 17, true);
        assertTrue(tasks.get(16).slots().isEmpty());
        TaskLoop loop = loop(tasks.get(16), u -> rows(u, 2));
        assertNull(loop.poll());
        assertTrue(reads.isEmpty());
    }

    // another task of the generation holds it; the config lists every round handed out
    @Test
    void aRoundAnotherTaskHoldsIsKnown() throws InterruptedException {
        Plan round = round(5, 1);
        commitRoundEntry(round);
        metadata.parts.add(part(41, 41, 0));
        List<TaskAssignment> tasks = Assignments.of(List.of(round), 2, true);
        TaskAssignment slotsOnly = tasks.get(0).units().isEmpty() ? tasks.get(0) : tasks.get(1);
        assertEquals(Map.of("all", List.of(5)), slotsOnly.rounds());
        TaskLoop loop = loop(slotsOnly, u -> rows(u, 2));
        assertEquals(2, loop.poll().size());
    }

    @Test
    void anActivePartitionWithNothingCommittedMissingFromTheConfigIsNotStale()
            throws InterruptedException {
        metadata.parts.add(part(40, 40, 0));
        TaskLoop loop = loop(Assignments.of(List.of(), 1, true).get(0), u -> rows(u, 2));
        assertEquals(2, loop.poll().size());
        assertEquals(List.of("all_40_40_0"), parts(reads));
    }

    // tasks.max 4 → 2: slot 5 moves from task 1 to task 1 of 2, with its delivered set
    @Test
    void aSlotMovedToAnotherTaskContinuesAfterItsDeliveredBlocks() throws InterruptedException {
        slotDelivered(5);
        metadata.parts.add(part(5, 5, 0));
        metadata.parts.add(part(20, 20, 0));
        assertEquals(5, Slots.slotOf(20));
        TaskAssignment before = Assignments.of(List.of(), 4, true).get(1);
        TaskAssignment after = Assignments.of(List.of(), 2, true).get(1);
        assertTrue(before.slots().contains(5) && after.slots().contains(5));
        TaskLoop loop = loop(after, u -> rows(u, 2));
        assertEquals(2, loop.poll().size());
        assertEquals(List.of("all_20_20_0"), parts(reads));
    }

    private static List<String> parts(List<ReadUnit> units) {
        return units.stream()
                .map(u -> u.part().orElseThrow())
                .collect(java.util.stream.Collectors.toList());
    }

    private TaskAssignment incrementalTask(int task, int tasks) {
        current = INCREMENTAL;
        return Assignments.of(List.of(), tasks, true).get(task);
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

    // --- several readers (reader.threads above 1) ---

    private static final Duration LIMIT = Duration.ofSeconds(20);

    private static SourceConfig readers(SourceConfig base, int threads) {
        Map<String, String> props = new HashMap<>(base.originalsStrings());
        props.put("reader.threads", Integer.toString(threads));
        return new SourceConfig(props);
    }

    // which tile of the plan a read is for
    private static int tileOf(Plan plan, ReadUnit unit) {
        for (PlanUnit planUnit : plan.units()) {
            if (planUnit.range().equals(unit.range())) {
                return planUnit.index();
            }
        }
        throw new AssertionError(unit + " isn't a tile of " + plan);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("the other reads never ran");
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException("cancelled", e);
        }
    }

    // a read that waits until it is cancelled
    private static ReadResult blockedUntilCancelled(CountDownLatch cancelled) {
        try {
            new CountDownLatch(1).await();
            throw new AssertionError("unreachable");
        } catch (InterruptedException e) {
            cancelled.countDown();
            throw new IllegalStateException("cancelled", e);
        }
    }

    private static List<Map<String, ?>> partitions(List<SourceRecord> records) {
        List<Map<String, ?>> keys = new ArrayList<>();
        records.forEach(r -> keys.add(r.sourcePartition()));
        return keys;
    }

    @Test
    void unitsReadAtOnceAreSentOneTransactionEachInTheOrderTheyWerePicked() {
        current = readers(CONFIG, 4);
        Plan plan = tiles(0, 4);
        CountDownLatch othersRead = new CountDownLatch(3);
        TaskLoop loop =
                loop(
                        plan,
                        u -> {
                            int tile = tileOf(plan, u);
                            if (tile == 0) {
                                await(othersRead); // the first pick finishes last
                            } else {
                                othersRead.countDown();
                            }
                            return rows(u, tile + 1);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    List<Integer> sizes = new ArrayList<>();
                    for (int poll = 0; poll < 4; poll++) {
                        sizes.add(loop.poll().size());
                    }
                    assertEquals(List.of(1, 2, 3, 4), sizes);
                });
        List<Map<String, ?>> units = new ArrayList<>();
        for (int unit = 0; unit < 4; unit++) {
            units.add(OffsetKeys.unit(TABLE, "all", 0, 0, unit));
        }
        assertEquals(units, partitions(committedLast), "one commit per unit, in pick order");
        assertEquals(4, reads.size());
    }

    @Test
    void oneFailingReaderStopsTheTaskAndTheReadsInFlightAreCancelled() {
        current = readers(CONFIG, 4);
        Plan plan = tiles(0, 4);
        CountDownLatch cancelled = new CountDownLatch(1);
        AtomicBoolean broken = new AtomicBoolean(true);
        TaskLoop loop =
                loop(
                        plan,
                        u -> {
                            int tile = tileOf(plan, u);
                            if (broken.get() && tile == 0) {
                                return blockedUntilCancelled(cancelled);
                            }
                            if (broken.get() && tile == 2) {
                                throw new IncompleteReadException("tile 2 broke");
                            }
                            return rows(u, 2);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    IncompleteReadException stop =
                            assertThrows(IncompleteReadException.class, loop::poll);
                    assertTrue(stop.getMessage().contains("tile 2 broke"), stop.getMessage());
                    assertTrue(cancelled.await(10, TimeUnit.SECONDS), "tile 0 was cancelled");
                });
        assertTrue(committedLast.isEmpty(), "nothing read before the failure is sent");
        // nothing was remembered: every tile is read and sent again, from the first
        broken.set(false);
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    for (int poll = 0; poll < 4; poll++) {
                        assertEquals(2, loop.poll().size());
                    }
                });
        assertEquals(
                OffsetKeys.unit(TABLE, "all", 0, 0, 0), committedLast.get(0).sourcePartition());
        assertEquals(4, committedLast.size());
    }

    // I-14: a slot's blocks count as delivered only once their batch was returned
    @Test
    void aFailedBatchLeavesTheSlotBlocksOfEveryUnitInFlightUndelivered() {
        current = readers(CONFIG, 4);
        assertEquals(Slots.slotOf(40), Slots.slotOf(55));
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(41, 41, 0));
        metadata.parts.add(part(55, 55, 0));
        AtomicBoolean broken = new AtomicBoolean(true);
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            if (broken.get() && u.part().orElseThrow().equals("all_55_55_0")) {
                                return new ReadResult(
                                        List.of(
                                                new ReadRow(
                                                        RowId.of("all", 55, 0),
                                                        "all_55_55_0",
                                                        List.of("not a number"))),
                                        IntervalSet.empty());
                            }
                            return rows(u, 2);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    boolean failed = false;
                    for (int poll = 0; poll < 3 && !failed; poll++) {
                        try {
                            loop.poll();
                        } catch (DataException e) {
                            failed = true;
                        }
                    }
                    assertTrue(failed);
                    broken.set(false);
                    for (int poll = 0; poll < 5; poll++) {
                        loop.poll();
                    }
                });
        assertEquals(3, committedLast.size(), "each unit committed once: " + committedLast);
        SourceRecord slot10 =
                committedLast.stream()
                        .filter(
                                r ->
                                        r.sourcePartition()
                                                .equals(
                                                        OffsetKeys.slot(
                                                                TABLE, "all", Slots.slotOf(55))))
                        .reduce((a, b) -> b)
                        .orElseThrow();
        assertEquals(
                Slots.toPositions(Slots.slotOf(40), IntervalSet.parse("40,55")),
                OffsetCodec.decodeSlot(
                                OffsetKeys.slot(TABLE, "all", Slots.slotOf(40)),
                                slot10.sourceOffset())
                        .positions());
    }

    @Test
    void stopCancelsTheReadsInFlightAndAPollWaitingForOneSendsNothing() throws Exception {
        current = readers(CONFIG, 2);
        CountDownLatch cancelled = new CountDownLatch(2);
        CountDownLatch started = new CountDownLatch(2);
        TaskLoop loop =
                loop(
                        tiles(0, 2),
                        u -> {
                            started.countDown();
                            return blockedUntilCancelled(cancelled);
                        });
        AtomicReference<List<SourceRecord>> polled = new AtomicReference<>(List.of());
        Thread poller =
                new Thread(
                        () -> {
                            try {
                                polled.set(loop.poll());
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        });
        poller.start();
        assertTrue(started.await(10, TimeUnit.SECONDS));
        loop.stop();
        poller.join(10_000);
        assertNull(polled.get(), "the poll waiting for a read returns nothing");
        assertTrue(cancelled.await(10, TimeUnit.SECONDS), "both reads were cancelled");
        assertNull(loop.poll());
        assertEquals(2, reads.size(), "nothing is read after stop");
        assertTrue(committedLast.isEmpty());
    }

    // R25: a sweep's first tile committed carries its plans, so until then one tile is read at once
    @Test
    void aSweepWaitingForItsCarrierIsReadOneTileAtATime() {
        current = readers(CONFIG, 4);
        Plan first = tiles(0, 3);
        Plan second = tiles(1, 3);
        CountDownLatch another = new CountDownLatch(1);
        AtomicBoolean carrying = new AtomicBoolean(true);
        AtomicBoolean together = new AtomicBoolean();
        TaskLoop loop =
                loop(
                        Assignments.of(List.of(first, second), 1).get(0),
                        u -> {
                            if (carrying.getAndSet(false)) {
                                // the carrier's read: a tile handed out with it would start now
                                try {
                                    together.set(another.await(300, TimeUnit.MILLISECONDS));
                                } catch (InterruptedException e) {
                                    throw new IllegalStateException(e);
                                }
                            } else {
                                another.countDown();
                            }
                            return rows(u, 5);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    List<SourceRecord> carrier = loop.poll();
                    assertEquals(
                            OffsetKeys.sweep(TABLE, "all", 0), carrier.get(2).sourcePartition());
                    for (int poll = 0; poll < 5; poll++) {
                        assertEquals(5, loop.poll().size());
                    }
                });
        assertTrue(!together.get(), "another tile of the sweep was read with its carrier");
        assertEquals(6, committedLast.size());
    }

    @Test
    void aUnitKnownToExceedTheRowCapIsReadAlone() {
        Map<String, String> props = new HashMap<>(readers(CONFIG, 4).originalsStrings());
        props.put("max.rows.per.transaction", "1000");
        current = new SourceConfig(props);
        String huge = "all_41_41_0";
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(new Part(huge, "all", 41, 41, 0, 5_000, "h"));
        metadata.parts.add(part(42, 42, 0));
        metadata.parts.add(part(43, 43, 0));
        AtomicInteger inFlight = new AtomicInteger();
        AtomicBoolean hugeInFlight = new AtomicBoolean();
        List<String> overlaps = Collections.synchronizedList(new ArrayList<>());
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            String part = u.part().orElseThrow();
                            boolean isHuge = part.equals(huge);
                            int reading = inFlight.incrementAndGet();
                            if (isHuge) {
                                hugeInFlight.set(true);
                            }
                            if ((isHuge && reading > 1) || (!isHuge && hugeInFlight.get())) {
                                overlaps.add(part);
                            }
                            try {
                                Thread.sleep(50);
                            } catch (InterruptedException e) {
                                throw new IllegalStateException(e);
                            }
                            if (isHuge) {
                                hugeInFlight.set(false);
                            }
                            inFlight.decrementAndGet();
                            return rows(u, 2);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    for (int poll = 0; poll < 4; poll++) {
                        assertEquals(2, loop.poll().size());
                    }
                });
        assertEquals(List.of(), overlaps, "read alongside the part above W");
        assertEquals(4, committedLast.size());
    }

    @Test
    void withFourReadersFreshPartsAreStillSentBeforeTilesAndMergedAwayAfter() {
        current = readers(CONFIG, 4);
        metadata.parts.add(part(40, 40, 0));
        metadata.parts.add(part(41, 41, 1));
        TaskLoop loop = loop(Assignments.of(List.of(plan(1)), 1, true).get(0), u -> rows(u, 2));
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    for (int poll = 0; poll < 3; poll++) {
                        assertEquals(2, loop.poll().size());
                    }
                });
        assertEquals(
                List.of(
                        OffsetKeys.slot(TABLE, "all", Slots.slotOf(40)),
                        OffsetKeys.unit(TABLE, "all", 0, 0, 0),
                        OffsetKeys.slot(TABLE, "all", Slots.slotOf(41))),
                partitions(committedLast));
    }

    // a value that can't be sent fails its read where it streams, not after the read
    @Test
    void aValueThatCantBeConvertedFailsOnTheReaderThread() {
        current = readers(CONFIG, 2);
        TaskLoop loop =
                loop(
                        plan(1),
                        u ->
                                new ReadResult(
                                        List.of(
                                                new ReadRow(
                                                        RowId.of("all", 1, 0),
                                                        "all_1_9_1",
                                                        List.of("not a number"))),
                                        IntervalSet.empty()));
        DataException e =
                assertTimeoutPreemptively(
                        LIMIT, () -> assertThrows(DataException.class, loop::poll));
        assertTrue(
                java.util.Arrays.stream(e.getStackTrace())
                        .anyMatch(f -> f.getClassName().startsWith(ReaderPool.class.getName())),
                "converted on a reader thread");
        assertTrue(committedLast.isEmpty());
    }

    // --- huge blocks in key slices ---

    private static final String HUGE = "all_41_41_0";
    private static final int HUGE_SLOT = Slots.slotOf(41);

    private static SourceConfig smallW(SourceConfig base) {
        Map<String, String> props = new HashMap<>(base.originalsStrings());
        props.put("max.rows.per.transaction", "1000");
        return new SourceConfig(props);
    }

    // block 41, 1,500 rows in three granules of 500 starting at id 0, 500, 1000: three slices at
    // W = 1,000 (tiles planned to 900 rows)
    private void hugeBlock(String... cuts) {
        current = smallW(current);
        metadata.parts.add(new Part(HUGE, "all", 41, 41, 0, 500L * cuts.length, "h"));
        for (String cut : cuts) {
            metadata.marks.add(new Mark(HUGE, 500, java.util.Optional.of(List.of(cut))));
        }
    }

    private Plan slicePlanOfHuge() {
        return new com.clickhouse.kafka.connect.source.plan.TilePlanner(1000)
                .plan(
                        "all",
                        0,
                        IntervalSet.of(41),
                        List.of(List.of("id", "UInt64")),
                        metadata.marks(metadata.parts, 1),
                        Map.of(HUGE, "h"))
                .get(0);
    }

    // what Connect keeps once the batch's transaction commits: the last value per key
    private void committed(List<SourceRecord> batch) {
        for (SourceRecord record : batch) {
            offsets.commit(record.sourcePartition(), new HashMap<>(record.sourceOffset()));
        }
    }

    private static Map<String, Object> sliceKey(int slice) {
        return OffsetKeys.slice(TABLE, "all", HUGE_SLOT, 41, slice);
    }

    private static Map<String, Object> slicePlanKey(Plan plan) {
        return OffsetKeys.slicePlan(TABLE, "all", HUGE_SLOT, 41, StoredPlan.of(plan).hash());
    }

    private static SlotProgress hugeSlot() {
        return SlotProgress.empty("all", HUGE_SLOT);
    }

    private static List<KeyRange> ranges(List<ReadUnit> units) {
        List<KeyRange> ranges = new ArrayList<>();
        units.forEach(u -> ranges.add(u.range()));
        return ranges;
    }

    private static List<KeyRange> ranges(Plan plan, int from) {
        List<KeyRange> ranges = new ArrayList<>();
        plan.units().subList(from, plan.units().size()).forEach(u -> ranges.add(u.range()));
        return ranges;
    }

    @Test
    void aBlockOverWIsReadInSlicesAndDeliveredWithTheLast() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        assertEquals(3, slices.units().size());
        String hash = StoredPlan.of(slices).hash();
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 3));
        Map<String, Object> slotKey = OffsetKeys.slot(TABLE, "all", HUGE_SLOT);
        SlotProgress slicing =
                hugeSlot()
                        .withSlicing(41, hash, IntervalSet.empty())
                        .withFingerprint(metadata.parts.get(0), metadata.parts);

        List<SourceRecord> first = loop.poll();
        assertEquals(List.of(slotKey, slicePlanKey(slices), sliceKey(0)), partitions(first));
        assertEquals(OffsetCodec.encode(slicing), first.get(0).sourceOffset(), "opens the block");
        assertEquals(
                OffsetCodec.encode(
                        com.clickhouse.kafka.connect.source.connect.offsets.SliceProgress.done(
                                hash, 3)),
                first.get(2).sourceOffset());

        List<SourceRecord> second = loop.poll();
        assertEquals(List.of(slicePlanKey(slices), sliceKey(1), sliceKey(1)), partitions(second));
        assertEquals(OffsetCodec.partial(), second.get(1).sourceOffset());

        List<SourceRecord> last = loop.poll();
        assertEquals(List.of(slicePlanKey(slices), slotKey, slotKey), partitions(last));
        SlotProgress delivered = slicing.withBlock(41, IntervalSet.empty());
        assertEquals(OffsetCodec.encode(delivered), last.get(2).sourceOffset());
        assertTrue(delivered.slicing().isEmpty());

        now += 10_000;
        assertNull(loop.poll(), "the block is delivered");
        assertTrue(
                reads.stream().allMatch(u -> u.kind() == ReadUnit.Kind.KEY_SLICE),
                reads.toString());
        assertEquals(ranges(slices, 0), ranges(reads));
        assertEquals(List.of(HUGE, HUGE, HUGE), parts(reads));
        assertEquals(3, committedLast.size());
    }

    @Test
    void aRestartMidSlicesContinuesWithTheSamePlan() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        TaskLoop before = loop(slotsOnly(), u -> rows(u, 3));
        committed(before.poll());
        before.stop();
        // the index looks different now: a plan made again would cut elsewhere
        metadata.marks.clear();
        metadata.marks.add(new Mark(HUGE, 750, java.util.Optional.of(List.of("0"))));
        metadata.marks.add(new Mark(HUGE, 750, java.util.Optional.of(List.of("700"))));
        reads.clear();

        TaskLoop after = loop(slotsOnly(), u -> rows(u, 3));
        committed(after.poll());
        List<SourceRecord> last = after.poll();
        committed(last);
        now += 10_000;
        assertNull(after.poll());
        assertEquals(ranges(slices, 1), ranges(reads), "the rest of the same plan, once each");
        SlotProgress slot =
                OffsetCodec.decodeSlot(
                        OffsetKeys.slot(TABLE, "all", HUGE_SLOT),
                        offsets.committed.get(OffsetKeys.slot(TABLE, "all", HUGE_SLOT)));
        assertTrue(slot.contains(41));
        assertTrue(slot.slicing().isEmpty());
    }

    @Test
    void aMergeMidSlicesReadsTheRestFromTheHoldingPart() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        String merged = "all_41_41_1";
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            boolean gone =
                                    u.part().orElseThrow().equals(HUGE)
                                            && metadata.parts.stream()
                                                    .noneMatch(p -> p.name().equals(HUGE));
                            return gone
                                    ? new ReadResult(List.of(), IntervalSet.of(41))
                                    : rows(u, 3);
                        });
        assertNotNull(loop.poll());
        metadata.parts.clear();
        metadata.parts.add(new Part(merged, "all", 41, 41, 1, 1_500, "m"));
        assertNull(loop.poll(), "the slice read from the part that went away is dropped");
        assertNotNull(loop.poll());
        List<SourceRecord> last = loop.poll();
        assertNotNull(last);
        now += 10_000;
        assertNull(loop.poll());
        assertTrue(
                reads.stream().allMatch(u -> u.kind() == ReadUnit.Kind.KEY_SLICE),
                reads.toString());
        assertEquals(List.of(HUGE, HUGE, merged, merged), parts(reads));
        List<KeyRange> expected = new ArrayList<>(ranges(slices, 0));
        expected.add(1, slices.units().get(1).range());
        assertEquals(expected, ranges(reads));
        assertEquals(3, committedLast.size());
        SlotProgress slot =
                OffsetCodec.decodeSlot(
                        OffsetKeys.slot(TABLE, "all", HUGE_SLOT),
                        last.get(last.size() - 1).sourceOffset());
        assertTrue(slot.contains(41));
    }

    @Test
    void slicesOfOneBlockAreReadAtOnceAndCommittedInPickOrder() {
        current = readers(CONFIG, 3);
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        CountDownLatch together = new CountDownLatch(3);
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            together.countDown();
                            await(together);
                            return rows(u, 3);
                        });
        assertTimeoutPreemptively(
                LIMIT,
                () -> {
                    for (int poll = 0; poll < 3; poll++) {
                        assertNotNull(loop.poll());
                    }
                });
        assertEquals(
                List.of(sliceKey(0), sliceKey(1), OffsetKeys.slot(TABLE, "all", HUGE_SLOT)),
                partitions(committedLast));
        assertEquals(3, reads.size());
        assertEquals(
                new java.util.HashSet<>(ranges(slices, 0)), new java.util.HashSet<>(ranges(reads)));
    }

    // I-14: nothing of a slice in a failed poll counts
    @Test
    void aFailedPollKeepsTheSliceAndItsBlockUndelivered() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        AtomicBoolean broken = new AtomicBoolean(true);
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> {
                            if (reads.size() == 2 && broken.getAndSet(false)) {
                                return new ReadResult(
                                        List.of(
                                                new ReadRow(
                                                        RowId.of("all", 41, 0),
                                                        HUGE,
                                                        List.of("not a number"))),
                                        IntervalSet.empty());
                            }
                            return rows(u, 3);
                        });
        assertNotNull(loop.poll());
        assertThrows(DataException.class, loop::poll);
        assertNotNull(loop.poll());
        assertNotNull(loop.poll());
        assertEquals(3, committedLast.size());
        Plan slices = slicePlanOfHuge();
        List<KeyRange> expected = new ArrayList<>(ranges(slices, 0));
        expected.add(1, slices.units().get(1).range());
        assertEquals(expected, ranges(reads), "the failed slice is read again, and only it");
    }

    // I-21: an empty last slice commits nothing; the block is delivered in memory only, and a
    // restart reads that slice again, never the others
    @Test
    void anEmptyLastSliceDeliversTheBlockInMemoryAndARestartReadsOnlyIt()
            throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        KeyRange lastRange = slices.units().get(2).range();
        Function<ReadUnit, ReadResult> source = u -> rows(u, u.range().equals(lastRange) ? 0 : 3);
        TaskLoop loop = loop(slotsOnly(), source);
        committed(loop.poll());
        committed(loop.poll());
        assertNull(loop.poll(), "nothing to send for an empty slice");
        now += 10_000;
        assertNull(loop.poll());
        assertEquals(3, reads.size(), "delivered in memory, not read again");
        loop.stop();

        reads.clear();
        TaskLoop after = loop(slotsOnly(), source);
        assertNull(after.poll());
        assertEquals(List.of(lastRange), ranges(reads));
    }

    // a slice of one row can't also name its block in the slot entry: a longer one goes first, and
    // once the block is open a slice of one row carries its plan inline
    @Test
    void aFirstSliceOfOneRowGoesAfterOneThatOpensTheBlock() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        KeyRange first = slices.units().get(0).range();
        KeyRange third = slices.units().get(2).range();
        TaskLoop loop =
                loop(
                        slotsOnly(),
                        u -> rows(u, u.range().equals(first) || u.range().equals(third) ? 1 : 3));
        Map<String, Object> slotKey = OffsetKeys.slot(TABLE, "all", HUGE_SLOT);
        assertNull(loop.poll(), "too short to open the block");
        List<SourceRecord> opening = loop.poll();
        assertEquals(List.of(slotKey, slicePlanKey(slices), sliceKey(1)), partitions(opening));
        List<SourceRecord> alone = loop.poll();
        assertEquals(List.of(sliceKey(2)), partitions(alone));
        assertEquals(StoredPlan.of(slices).json(), alone.get(0).sourceOffset().get("sp"));
        List<SourceRecord> last = loop.poll();
        assertEquals(List.of(slotKey), partitions(last));
        assertTrue(OffsetCodec.decodeSlot(slotKey, last.get(0).sourceOffset()).contains(41));
        now += 10_000;
        assertNull(loop.poll());
        assertEquals(List.of(first, slices.units().get(1).range(), third, first), ranges(reads));
        assertEquals(3, committedLast.size());
    }

    // nothing of the block was committed and no slice can open it: the block is read whole
    @Test
    void aBlockWhoseSlicesAllReadOneRowIsReadWhole() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        TaskLoop loop =
                loop(slotsOnly(), u -> rows(u, u.kind() == ReadUnit.Kind.KEY_SLICE ? 1 : 3));
        List<SourceRecord> sent = null;
        for (int poll = 0; poll < 6 && sent == null; poll++) {
            sent = loop.poll();
        }
        assertNotNull(sent);
        assertEquals(ReadUnit.Kind.FRESH_PART, reads.get(reads.size() - 1).kind());
        assertEquals(OffsetKeys.slot(TABLE, "all", HUGE_SLOT), sent.get(2).sourcePartition());
        assertTrue(
                OffsetCodec.decodeSlot(
                                OffsetKeys.slot(TABLE, "all", HUGE_SLOT),
                                sent.get(2).sourceOffset())
                        .contains(41));
        now += 10_000;
        assertNull(loop.poll());
        assertEquals(1, committedLast.size());
    }

    @Test
    void aBlockBeingSlicedWithoutACommittedPlanStops() {
        hugeBlock("0", "500", "1000");
        String hash = StoredPlan.of(slicePlanOfHuge()).hash();
        offsets.commit(
                OffsetKeys.slot(TABLE, "all", HUGE_SLOT),
                OffsetCodec.encode(hugeSlot().withSlicing(41, hash, IntervalSet.empty())));
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 3));
        IdentityConflictException e = assertThrows(IdentityConflictException.class, loop::poll);
        assertTrue(e.getMessage().contains("41"), e.getMessage());
        assertTrue(reads.isEmpty());
    }

    @Test
    void slicesCommittedUnderAnotherPlanStop() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        TaskLoop before = loop(slotsOnly(), u -> rows(u, 3));
        committed(before.poll());
        before.stop();
        offsets.commit(
                sliceKey(1),
                OffsetCodec.encode(
                        com.clickhouse.kafka.connect.source.connect.offsets.SliceProgress.done(
                                "0123456789abcdef0123456789abcdef", 3)));
        TaskLoop after = loop(slotsOnly(), u -> rows(u, 3));
        IdentityConflictException e = assertThrows(IdentityConflictException.class, after::poll);
        assertTrue(e.getMessage().contains("disagree"), e.getMessage());
    }

    // the fresh part is lost mid-slices and the next insert gets block 41 again: the rest of the
    // slices would read other rows
    @Test
    void aBlockNumberGivenOutAgainMidSlicesStopsTheTask() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, 3));
        assertNotNull(loop.poll());
        metadata.parts.set(0, new Part(HUGE, "all", 41, 41, 0, 1_500, "other"));
        now += GuardTimings.MIN_INTERVAL_MS;
        ReusedBlockNumberException stop =
                assertThrows(ReusedBlockNumberException.class, loop::poll);
        assertTrue(stop.getMessage().contains("block 41"), stop.getMessage());
        assertEquals(1, reads.size());
    }

    // the first slice read nothing, then the part was lost and its number given to a new insert
    // under the same name: the slice plan's fingerprint no longer matches, so no slice is read
    @Test
    void aReusedNumberAfterEmptySlicesStopsBeforeTheNextSlice() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        KeyRange first = slicePlanOfHuge().units().get(0).range();
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, u.range().equals(first) ? 0 : 3));
        assertNull(loop.poll(), "an empty slice sends nothing");
        metadata.parts.set(0, new Part(HUGE, "all", 41, 41, 0, 1_500, "other"));
        now += 10_000;
        ReusedBlockNumberException stop =
                assertThrows(ReusedBlockNumberException.class, loop::poll);
        assertTrue(stop.getMessage().contains("block 41"), stop.getMessage());
        assertEquals(1, reads.size(), "no slice read from the new insert");
        assertTrue(committedLast.isEmpty());
    }

    // the block merged before its first slice with rows: the slot entry that opens it keeps the
    // fingerprint its slice plan was made from, not one of the holding part
    @Test
    void aBlockOpenedFromItsHoldingPartKeepsThePlansFingerprint() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        KeyRange first = slices.units().get(0).range();
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, u.range().equals(first) ? 0 : 3));
        assertNull(loop.poll());
        metadata.parts.clear();
        metadata.parts.add(new Part("all_41_41_1", "all", 41, 41, 1, 1_500, "m"));
        now += 10_000;
        List<SourceRecord> opening = null;
        for (int poll = 0; poll < 3 && opening == null; poll++) {
            opening = loop.poll();
        }
        assertNotNull(opening);
        Map<String, Object> slotKey = OffsetKeys.slot(TABLE, "all", HUGE_SLOT);
        SlotProgress slot = OffsetCodec.decodeSlot(slotKey, opening.get(0).sourceOffset());
        assertEquals(Map.of(41L, StoredPlan.of(slices).hash()), slot.slicing());
        assertEquals(Map.of(HUGE, "h"), slot.fingerprints());
    }

    // a slice found empty is empty of the part it was read from: once a merge holds the block, it
    // is read again from the holding part, which may hold another insert under a reused number
    @Test
    void anEmptySliceIsReadAgainFromTheHoldingPartAfterAMerge() throws InterruptedException {
        hugeBlock("0", "500", "1000");
        Plan slices = slicePlanOfHuge();
        KeyRange first = slices.units().get(0).range();
        String merged = "all_41_41_1";
        TaskLoop loop = loop(slotsOnly(), u -> rows(u, u.range().equals(first) ? 0 : 3));
        assertNull(loop.poll());
        metadata.parts.clear();
        metadata.parts.add(new Part(merged, "all", 41, 41, 1, 1_500, "m"));
        now += 10_000;
        for (int poll = 0; poll < 5; poll++) {
            loop.poll();
        }
        now += 10_000;
        assertNull(loop.poll());
        assertEquals(List.of(HUGE, merged, merged, merged), parts(reads));
        List<KeyRange> expected = new ArrayList<>(ranges(slices, 0));
        expected.add(0, first);
        assertEquals(expected, ranges(reads));
        assertEquals(2, committedLast.size());
    }
}
