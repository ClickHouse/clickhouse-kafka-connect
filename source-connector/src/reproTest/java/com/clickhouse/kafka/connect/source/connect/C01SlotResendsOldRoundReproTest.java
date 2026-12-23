package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.connect.offsets.UnitProgress;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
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
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.port.RecordedEvents;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * C01: a slot-only task never checks the committed plan of a catch-up round it doesn't hold, so
 * after a connector restart its slot re-sends a block that an old committed round already sent.
 *
 * <p>Scenario: generation 1 (old connector instance) hands out round 1 as {@code R1_OLD}, closed
 * set 20-29 plus block B, and commits its first tile before fencing. The restarted connector's
 * handout is empty, so it cuts a new round 1, {@code R1_NEW}, from the current backlog; its budget
 * cut leaves B out (closed set 20-29). Generation 2 has two tasks: one holds {@code R1_NEW}'s tile,
 * the other only slots, including B's slot. That slot-only task knows round 1 by its number only
 * ({@code ClosedSetCheck.unknownRounds} skips it) and probes no plan of it ({@code
 * OffsetStore.read} walks {@code assignment.sweeps()}, its held plans' sweeps: none), and B lies
 * outside every closed set it knows. So it reads and commits B a second time. I-12 says it must
 * compare its config with the committed plan of every sweep first, and wait (stale).
 *
 * <p>Fails until C01 is fixed.
 */
class C01SlotResendsOldRoundReproTest {

    private static final String TABLE = "shop.orders";
    private static final String PARTITION = "all";
    private static final int ROUND = 1;
    private static final int TASKS = 2;

    // default mode snapshot_then_incremental: tiles and slots
    private static final SourceConfig CONFIG =
            new SourceConfig(
                    Map.of(
                            "clickhouse.url", "http://localhost:8123",
                            "clickhouse.database", "shop",
                            "clickhouse.table", "orders",
                            "topic", "orders",
                            "reader.threads", "1"));

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final List<ReadUnit> reads = Collections.synchronizedList(new ArrayList<>());
    private final List<SourceRecord> committed = new ArrayList<>();
    private final RecordedEvents events = new RecordedEvents();
    private final List<TaskLoop> loops = new ArrayList<>();

    @AfterEach
    void stopLoops() {
        loops.forEach(TaskLoop::stop);
    }

    @Test
    void aSlotOnlyTaskDoesNotResendABlockOfACommittedRoundItsGenerationPlannedDifferently()
            throws InterruptedException {
        Plan newRound = round(IntervalSet.range(20, 29));
        List<TaskAssignment> generation2 = Assignments.of(List.of(newRound), TASKS, true);
        TaskAssignment slotOnly =
                generation2.stream().filter(t -> t.units().isEmpty()).findFirst().orElseThrow();
        long blockB = blockOwnedBy(slotOnly);
        Plan oldRound = round(IntervalSet.range(20, 29).union(IntervalSet.of(blockB)));
        // generation 1 committed the first tile of R1_OLD, which read block B, before fencing
        commitFirstTile(oldRound);
        metadata.parts.add(part(20, 29, 1));
        metadata.parts.add(part(blockB, blockB, 0));
        assertEquals(Map.of(PARTITION, List.of(ROUND)), slotOnly.rounds());
        assertTrue(
                !slotOnly.closedSets().get(PARTITION).contains(blockB),
                "setup: B lies outside every closed set of generation 2");

        TaskLoop loop = loop(slotOnly);
        List<SourceRecord> sent = new ArrayList<>();
        for (int poll = 0; poll < 2; poll++) {
            List<SourceRecord> batch = loop.poll();
            if (batch != null) {
                sent.addAll(batch);
            }
        }

        List<String> partsRead =
                reads.stream().map(ReadUnit::toString).collect(Collectors.toList());
        assertTrue(
                reads.isEmpty() && sent.isEmpty(),
                "C01: the slot-only task re-sent block "
                        + blockB
                        + " (read "
                        + partsRead
                        + ", "
                        + sent.size()
                        + " records) although committed round "
                        + ROUND
                        + " is plan "
                        + StoredPlan.of(oldRound).hash()
                        + ", not its generation's "
                        + StoredPlan.of(newRound).hash()
                        + ", which already holds that block; it must go stale (I-12)");
    }

    // a fresh block whose slot the task reads
    private static long blockOwnedBy(TaskAssignment task) {
        for (long block = 40; ; block++) {
            if (task.slots().contains(Slots.slotOf(block))) {
                return block;
            }
        }
    }

    private static Plan round(IntervalSet closedSet) {
        return Plan.of(
                PARTITION,
                ROUND,
                0,
                closedSet,
                List.of(List.of("id", "UInt64")),
                List.of(PlanUnit.tile(0, KeyRange.all(), 10)),
                Map.of());
    }

    // the first unit of a round carries its plan entry and its sweep entry, then its done value
    private void commitFirstTile(Plan round) {
        StoredPlan stored = StoredPlan.of(round);
        offsets.commit(
                OffsetKeys.plan(TABLE, PARTITION, ROUND, 0, stored.hash()),
                OffsetCodec.encode(stored));
        offsets.commit(
                OffsetKeys.sweep(TABLE, PARTITION, ROUND),
                OffsetCodec.encodeSweep(List.of(stored)));
        offsets.commit(
                OffsetKeys.unit(TABLE, PARTITION, ROUND, 0, 0),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 2)));
    }

    private static Part part(long min, long max, int level) {
        return new Part(
                PARTITION + "_" + min + "_" + max + "_" + level,
                PARTITION,
                min,
                max,
                level,
                2,
                "h");
    }

    private static ReadResult rows(ReadUnit unit, int count) {
        List<ReadRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(
                    new ReadRow(
                            RowId.of(PARTITION, 1, i),
                            unit.part().orElse("all_1_9_1"),
                            List.of((long) i)));
        }
        return new ReadResult(rows, IntervalSet.empty());
    }

    private TaskLoop loop(TaskAssignment assignment) {
        Clock clock = Clock.fixed(Instant.ofEpochMilli(1_000_000), ZoneOffset.UTC);
        TaskLoop loop =
                new TaskLoop(
                        CONFIG,
                        assignment,
                        unit -> {
                            reads.add(unit);
                            return rows(unit, 2);
                        },
                        new RecordBuilder(
                                CONFIG,
                                SHAPE,
                                ConverterChain.builtIn(BuiltInConverters.of(CONFIG))),
                        metadata,
                        offsets,
                        RuntimeGuards.of(
                                CONFIG,
                                Validators.builtIn(),
                                metadata,
                                new FakeHistory(),
                                metadata.info(),
                                "26.8.1.1",
                                Retries.none(),
                                clock),
                        new TransactionContext() {
                            @Override
                            public void commitTransaction() {
                                throw new AssertionError("only record-based commits");
                            }

                            @Override
                            public void commitTransaction(SourceRecord record) {
                                committed.add(record);
                            }

                            @Override
                            public void abortTransaction() {
                                throw new AssertionError("never abort");
                            }

                            @Override
                            public void abortTransaction(SourceRecord record) {
                                throw new AssertionError("never abort");
                            }
                        },
                        Retries.none(),
                        clock,
                        ms -> {},
                        events);
        loops.add(loop);
        return loop;
    }
}
