package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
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
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.port.UnitSource;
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
 * C03: committed progress carries no table identity, so a table dropped and re-created under the
 * same name while no task runs inherits the old table's progress and its rows are skipped.
 *
 * <p>Scenario: a ReplicatedMergeTree table (block numbers from Keeper, so no fingerprint check)
 * gets blocks 0 and 1, and the task sends and commits both through the real start path ({@link
 * TaskFactory#loop}). The task stops; the table is dropped and created again with a new UUID, and
 * an insert gets block 0 again ({@code all_0_0_0}, as on a 25.8 container). The task starts again
 * on the same committed offsets: it must either stop (the offsets belong to another table) or send
 * the new block 0. Today it does neither: block 0 is in the old slot's delivered set, the
 * start-time UUID is the new one, so every check passes and the row is never sent.
 *
 * <p>Fails until C03 is fixed.
 */
class C03RecreatedTableReproTest {

    private static final String TABLE = "shop.orders";
    private static final String REPLICATED = "ReplicatedMergeTree";
    private static final String OLD_UUID = "1c802bb6-0000-0000-0000-000000000001";
    private static final String NEW_UUID = "f67526ee-0000-0000-0000-000000000002";
    private static final int POLLS = 6;

    private static final Map<String, String> PROPS =
            Map.of(
                    "clickhouse.url", "http://localhost:8123",
                    "clickhouse.database", "shop",
                    "clickhouse.table", "orders",
                    "topic", "orders",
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
    private final List<TaskLoop> loops = new ArrayList<>();

    // Connect's part: a committed transaction stores the last offset of each key it carried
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
    void stopLoops() {
        loops.forEach(TaskLoop::stop);
    }

    @Test
    void aTableCreatedAgainWhileStoppedIsNotSkippedSilently() throws InterruptedException {
        // the old table: blocks 0 and 1, both sent and committed
        metadata.recreate(REPLICATED, OLD_UUID);
        metadata.parts.add(part(0, "old"));
        metadata.parts.add(part(1, "old"));
        TaskLoop first = start();
        for (int i = 0; i < POLLS; i++) {
            commit(first.poll());
        }
        first.stop();
        Map<String, Object> slotKey = OffsetKeys.slot(TABLE, "all", Slots.slotOf(0));
        assertTrue(
                offsets.committed.containsKey(slotKey)
                        && !"".equals(offsets.committed.get(slotKey).get("dl")),
                "setup: block 0 of the old table should be committed as delivered");

        // dropped and created again while no task runs; the first insert gets block 0 again
        metadata.recreate(REPLICATED, NEW_UUID);
        metadata.parts.clear();
        metadata.parts.add(part(0, "new"));
        reads.clear();

        TaskLoop again = start();
        int sent = 0;
        for (int i = 0; i < POLLS; i++) {
            List<SourceRecord> batch;
            try {
                batch = again.poll();
            } catch (SourceConnectorException stop) {
                return; // correct: the committed progress belongs to the old table
            }
            sent += batch == null ? 0 : batch.size();
        }
        if (sent == 0) {
            fail(
                    "C03: the table was created again (UUID "
                            + OLD_UUID
                            + " -> "
                            + NEW_UUID
                            + ") while the task was stopped; the task neither stopped nor sent"
                            + " the new table's block 0: it took the old table's committed"
                            + " progress as its own and skipped the row silently (reads after"
                            + " restart: "
                            + reads
                            + ")");
        }
    }

    private TaskLoop start() {
        TaskAssignment assignment = Assignments.of(List.of(), 1, true).get(0);
        UnitSource source =
                unit -> {
                    reads.add(unit);
                    return rows(unit);
                };
        TaskParts parts =
                new TaskParts(
                        null,
                        source,
                        new RecordBuilder(
                                config,
                                SHAPE,
                                ConverterChain.builtIn(BuiltInConverters.of(config))),
                        metadata,
                        history,
                        metadata.info(),
                        "26.8.1.1");
        TaskLoop loop =
                TaskFactory.loop(
                        config,
                        PlanningAccess.encode(PROPS, assignment),
                        parts,
                        context,
                        transactions);
        loops.add(loop);
        return loop;
    }

    private void commit(List<SourceRecord> batch) {
        if (batch == null) {
            return;
        }
        for (SourceRecord record : batch) {
            @SuppressWarnings("unchecked")
            Map<String, Object> value = (Map<String, Object>) record.sourceOffset();
            offsets.commit(record.sourcePartition(), value);
        }
    }

    private static Part part(long block, String hash) {
        return new Part("all_" + block + "_" + block + "_0", "all", block, block, 0, 1, hash);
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
