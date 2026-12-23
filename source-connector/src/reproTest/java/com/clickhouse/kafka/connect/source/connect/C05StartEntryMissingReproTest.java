package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.planning.PlanningAccess;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.source.TransactionContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * C05: a missing start entry is taken as "first start" even when slot progress exists, so task 0
 * records a new start set that holds the backlog inserted while the connector was stopped, and that
 * backlog is never sent.
 *
 * <p>Scenario ({@code mode=incremental}, one task): the slots already delivered block 40, so the
 * connector ran before; the start entry {@code {t, start: 1}} is gone (an operator tombstoned it
 * alone through {@code PATCH /offsets}, which {@code alterOffsets} accepts, or the mode was
 * switched from {@code snapshot_then_incremental}, which never writes one). Block 41 was inserted
 * while the connector was stopped. On start the task must either stop (the offsets are
 * inconsistent, I-17) or send block 41. Today task 0 records a new start set {@code all: 40-41} and
 * then skips block 41 as "present at the first start".
 *
 * <p>Fails until C05 is fixed.
 */
class C05StartEntryMissingReproTest {

    private static final String TABLE = "shop.orders";
    private static final long DELIVERED = 40;
    private static final long BACKLOG = 41;
    private static final int POLLS = 6;

    private static final Map<String, String> PROPS =
            Map.of(
                    "clickhouse.url", "http://localhost:8123",
                    "clickhouse.database", "shop",
                    "clickhouse.table", "orders",
                    "topic", "orders",
                    "mode", "incremental",
                    "poll.interval.ms", "10",
                    "coverage.timeout.ms", "5000",
                    "reader.threads", "1");

    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    private final SourceConfig config = new SourceConfig(PROPS);
    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeHistory history = new FakeHistory();
    private final List<ReadUnit> reads = new ArrayList<>();
    private TaskLoop loop;

    private final TransactionContext transactions =
            new TransactionContext() {
                @Override
                public void commitTransaction() {
                    throw new AssertionError("only record-based commits");
                }

                @Override
                public void commitTransaction(SourceRecord record) {}

                @Override
                public void abortTransaction() {
                    throw new AssertionError("never abort");
                }

                @Override
                public void abortTransaction(SourceRecord record) {
                    throw new AssertionError("never abort");
                }
            };

    private final SourceTaskContext context =
            new SourceTaskContext() {
                @Override
                public Map<String, String> configs() {
                    return PROPS;
                }

                @Override
                public OffsetStorageReader offsetStorageReader() {
                    return offsets;
                }
            };

    @AfterEach
    void stopLoop() {
        if (loop != null) {
            loop.stop();
        }
    }

    @Test
    void aMissingStartEntryWithSlotProgressDoesntSkipTheBacklog() throws InterruptedException {
        int slot = Slots.slotOf(DELIVERED);
        offsets.commit(
                OffsetKeys.slot(TABLE, "all", slot),
                OffsetCodec.encode(
                        SlotProgress.empty("all", slot).withBlock(DELIVERED, IntervalSet.empty())));
        metadata.parts.add(part(DELIVERED));
        metadata.parts.add(part(BACKLOG));

        loop = start();
        List<String> sent = new ArrayList<>();
        for (int i = 0; i < POLLS; i++) {
            List<SourceRecord> batch;
            try {
                batch = loop.poll();
            } catch (SourceConnectorException stop) {
                return; // correct: the start entry is missing while slot progress exists
            }
            if (batch == null) {
                continue;
            }
            for (SourceRecord record : batch) {
                sent.add(record.topic() + " " + record.sourcePartition());
                @SuppressWarnings("unchecked")
                Map<String, Object> value = (Map<String, Object>) record.sourceOffset();
                offsets.commit(record.sourcePartition(), value);
            }
        }
        boolean backlogRead = reads.stream().anyMatch(u -> u.requiredBlocks().contains(BACKLOG));
        if (!backlogRead) {
            fail(
                    "C05: the start entry was missing while slot "
                            + slot
                            + " had committed block "
                            + DELIVERED
                            + "; task 0 neither stopped nor sent block "
                            + BACKLOG
                            + " (inserted while stopped): it recorded a new start set and skipped"
                            + " the backlog silently (sent: "
                            + sent
                            + ", start entry now: "
                            + offsets.committed.get(OffsetKeys.start(TABLE))
                            + ")");
        }
    }

    private TaskLoop start() {
        TaskAssignment assignment = Assignments.of(List.of(), 1, true).get(0);
        TaskParts parts =
                new TaskParts(
                        null,
                        unit -> {
                            reads.add(unit);
                            return rows(unit);
                        },
                        new RecordBuilder(
                                config,
                                SHAPE,
                                ConverterChain.builtIn(BuiltInConverters.of(config))),
                        metadata,
                        history,
                        metadata.info(),
                        "26.8.1.1");
        return TaskFactory.loop(
                config, PlanningAccess.encode(PROPS, assignment), parts, context, transactions);
    }

    private static Part part(long block) {
        return new Part(
                "all_" + block + "_" + block + "_0", "all", block, block, 0, 1, "h" + block);
    }

    private static ReadResult rows(ReadUnit unit) {
        List<ReadRow> rows = new ArrayList<>();
        for (long[] range : unit.requiredBlocks().ranges()) {
            for (long block = range[0]; block <= range[1]; block++) {
                rows.add(
                        new ReadRow(
                                RowId.of(unit.partition(), block, 0),
                                unit.part().orElse("all_" + block + "_" + block + "_0"),
                                List.of(block)));
            }
        }
        return new ReadResult(rows, IntervalSet.empty());
    }
}
