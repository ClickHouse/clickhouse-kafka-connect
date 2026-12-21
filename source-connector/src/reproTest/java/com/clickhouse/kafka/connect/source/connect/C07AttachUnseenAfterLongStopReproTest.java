package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.GuardTimings;
import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.AttachedPartException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.port.TableHistory;
import com.clickhouse.kafka.connect.source.model.port.UnitSource;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * C07: attach evidence older than the first cycle's fixed 10-minute look-back is never read, so a
 * part attached while no task ran for longer than that goes unseen and its rows are lost.
 *
 * <p>Scenario, below {@code fail.on.attach.below.version} (25.8): a task delivers block 40 of a
 * slot and commits its offsets, then stops. 20 minutes later a new task starts from those offsets.
 * 15 minutes before it started (5 minutes into the stop), a merged part {@code all_4_4_1} with rows
 * was attached into the table: the part log holds its {@code NewPart}. The new task's first cycle
 * reads only {@link RuntimeGuards#FIRST_LOOKBACK_S} back, misses the event and goes on. (The same
 * window gap applies to {@code query_log}; a missing log or an unreachable replica, the other half
 * of C07, needs the real {@code PartLogSource} and is described in the fix design.)
 *
 * <p>Fails until C07 is fixed.
 */
class C07AttachUnseenAfterLongStopReproTest {

    private static final long STOP_S = 20 * 60;
    private static final long ATTACHED_AGO_S = 15 * 60;

    private static final SourceConfig CONFIG =
            new SourceConfig(
                    Map.of(
                            "clickhouse.url", "http://localhost:8123",
                            "clickhouse.database", "shop",
                            "clickhouse.table", "orders",
                            "topic", "orders",
                            "coverage.timeout.ms", "5000",
                            "reader.threads", "1"));

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    /** The logs as ClickHouse reads them: only events inside the look-back asked for. */
    private static final class WindowedHistory implements TableHistory {
        final List<PartEvent> partEvents = new ArrayList<>();
        final List<Long> lookbacks = new ArrayList<>();

        @Override
        public List<PartEvent> partEvents(long lookbackSeconds) {
            lookbacks.add(lookbackSeconds);
            return partEvents.stream()
                    .filter(e -> e.ageSeconds() <= lookbackSeconds)
                    .collect(Collectors.toList());
        }

        @Override
        public List<LoggedStatement> statements(long lookbackSeconds) {
            return List.of();
        }

        @Override
        public long uptimeSeconds() {
            return 1_000_000;
        }
    }

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final WindowedHistory history = new WindowedHistory();
    private final List<TaskLoop> loops = new ArrayList<>();
    private volatile long now = 1_000_000_000L;

    private final Clock clock =
            new Clock() {
                @Override
                public ZoneId getZone() {
                    return ZoneOffset.UTC;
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

    // Connect commits a batch's offsets with its transaction
    private final TransactionContext transactions =
            new TransactionContext() {
                @Override
                public void commitTransaction() {}

                @Override
                public void commitTransaction(SourceRecord record) {}

                @Override
                public void abortTransaction() {}

                @Override
                public void abortTransaction(SourceRecord record) {}
            };

    private static ReadResult twoRows(ReadUnit unit) {
        List<ReadRow> rows = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            rows.add(new ReadRow(RowId.of("all", 40, i), "all_40_40_0", List.of((long) i)));
        }
        return new ReadResult(rows, IntervalSet.empty());
    }

    // a task of the slots only, at version 25.8 where ATTACH is checked
    private TaskLoop task() {
        UnitSource reader = C07AttachUnseenAfterLongStopReproTest::twoRows;
        RecordBuilder records =
                new RecordBuilder(
                        CONFIG, SHAPE, ConverterChain.builtIn(BuiltInConverters.of(CONFIG)));
        TaskLoop loop =
                new TaskLoop(
                        CONFIG,
                        Assignments.of(List.of(), 1, true).get(0),
                        reader,
                        records,
                        metadata,
                        offsets,
                        RuntimeGuards.of(
                                CONFIG,
                                Validators.builtIn(),
                                metadata,
                                history,
                                metadata.info(),
                                "25.8.3.1",
                                Retries.none(),
                                clock),
                        transactions,
                        Retries.none(),
                        clock,
                        ms -> now += ms);
        loops.add(loop);
        return loop;
    }

    @AfterEach
    void stopLoops() {
        loops.forEach(TaskLoop::stop);
    }

    @Test
    void aNewTaskSeesAnAttachMadeDuringALongStop() throws InterruptedException {
        metadata.parts.add(new Part("all_40_40_0", "all", 40, 40, 0, 2, "h"));
        TaskLoop first = task();
        List<SourceRecord> batch = first.poll();
        assertNotNull(batch, "the first task delivers block 40");
        batch.forEach(
                r ->
                        offsets.commit(
                                r.sourcePartition(),
                                new HashMap<String, Object>(r.sourceOffset())));
        first.stop();

        // no task runs for 20 minutes; 5 minutes in, a merged part is attached
        now += STOP_S * 1_000;
        metadata.parts.add(new Part("all_4_4_1", "all", 4, 4, 1, 2, "a"));
        history.partEvents.add(
                new PartEvent("all_4_4_1", PartEvent.Type.NEW_PART, 2, ATTACHED_AGO_S));

        TaskLoop second = task();
        assertThrows(
                AttachedPartException.class,
                second::poll,
                () ->
                        "C07: the new task read the logs only "
                                + GuardTimings.FIRST_LOOKBACK_S
                                + " s back (asked: "
                                + history.lookbacks
                                + "), so the attach of all_4_4_1 "
                                + ATTACHED_AGO_S
                                + " s ago, during a "
                                + STOP_S
                                + " s stop, went unseen and its rows are lost");
    }
}
