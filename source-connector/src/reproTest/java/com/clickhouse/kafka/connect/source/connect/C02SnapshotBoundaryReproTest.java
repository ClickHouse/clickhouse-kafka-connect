package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.RuntimeGuards;
import com.clickhouse.kafka.connect.source.connect.planning.TaskConfigs;
import com.clickhouse.kafka.connect.source.connect.record.RecordBuilder;
import com.clickhouse.kafka.connect.source.convert.BuiltInConverters;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import com.clickhouse.kafka.connect.source.model.port.RecordedEvents;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.TransactionContext;
import org.junit.jupiter.api.Test;

/**
 * C02: {@code snapshot} mode has no durable snapshot boundary, so a later {@code taskConfigs} plans
 * partitions, and new blocks of partitions with nothing committed, that weren't there at the start.
 *
 * <p>Scenario: the table holds January (partition {@code 202401}, block 1) and February ({@code
 * 202402}, block 1) when the connector first starts in mode {@code snapshot}; generation 1 commits
 * a tile. Then March gets its first row ({@code 202403}, block 1), and February a second insert
 * (block 2). The connector restarts (a config change such as {@code tasks.max}, or the loss of its
 * worker), so its handout is empty and {@code SnapshotPlanning} re-derives the snapshot from the
 * active parts: the partition with a committed tile is adopted as committed, but March gets a fresh
 * plan, and February, if nothing of it is committed, is cut again over blocks 1-2. Those rows
 * weren't present at the start, so mode {@code snapshot} must not send them ("the rows present at
 * the start").
 *
 * <p>Fails until C02 is fixed.
 */
class C02SnapshotBoundaryReproTest {

    private static final String TABLE = "shop.orders";
    private static final String JANUARY = "202401";
    private static final String FEBRUARY = "202402";
    private static final String MARCH = "202403";

    private static final int MAX_POLLS = 10;
    private static final int ROWS_PER_READ = 2;
    private static final ReadShape SHAPE =
            ReadShape.of(List.of(new Column("id", "Int64", "", "", true)));

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();
    private final Map<String, String> props = props();

    private static Map<String, String> props() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("mode", "snapshot");
        props.put("max.rows.per.transaction", "1000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
    }

    @Test
    void aRestartedSnapshotPlansOnlyTheBlocksPresentAtTheFirstStart() throws InterruptedException {
        part(JANUARY, 1);
        part(FEBRUARY, 1);
        ConnectorParts first = started();
        List<Map<String, String>> generation1 = first.taskConfigs(props, 1);
        Map<String, IntervalSet> atStart = closedSets(plansOf(generation1));
        assertEquals(
                Map.of(JANUARY, IntervalSet.of(1), FEBRUARY, IntervalSet.of(1)),
                atStart,
                "setup: the first generation plans both partitions");
        runUntilATileIsCommitted(TaskConfigs.decode(generation1.get(0)));
        first.close();

        part(MARCH, 1);
        part(FEBRUARY, 2);
        Map<String, IntervalSet> afterRestart =
                closedSets(plansOf(started().taskConfigs(props, 1)));

        Map<String, IntervalSet> beyondStart = new TreeMap<>();
        afterRestart.forEach(
                (partition, blocks) -> {
                    IntervalSet extra =
                            blocks.minus(atStart.getOrDefault(partition, IntervalSet.empty()));
                    if (!extra.isEmpty()) {
                        beyondStart.put(partition, extra);
                    }
                });
        assertTrue(
                beyondStart.isEmpty(),
                "C02: after a restart the snapshot plans "
                        + afterRestart
                        + ", so blocks "
                        + beyondStart
                        + " inserted after the first start "
                        + atStart
                        + " are sent in mode snapshot");
    }

    // a new connector instance: Connect starts one after a restart, with an empty handout
    private ConnectorParts started() {
        return ConnectorParts.of(new SourceConfig(props), metadata, offsets, () -> {});
    }

    private static List<Plan> plansOf(List<Map<String, String>> configs) {
        List<Plan> plans = new ArrayList<>();
        for (Map<String, String> config : configs) {
            for (Plan plan : TaskConfigs.decode(config).heldPlans()) {
                if (!plans.contains(plan)) {
                    plans.add(plan);
                }
            }
        }
        return plans;
    }

    private static Map<String, IntervalSet> closedSets(List<Plan> plans) {
        Map<String, IntervalSet> sets = new TreeMap<>();
        for (Plan plan : plans) {
            sets.merge(plan.partition(), plan.closedSet(), IntervalSet::union);
        }
        return sets;
    }

    // generation 1 runs as Connect runs it: every record's offset is committed with its batch, so
    // whatever the task commits first (a fix's boundary entry, then tiles) lands in the offsets
    private void runUntilATileIsCommitted(TaskAssignment task) throws InterruptedException {
        Clock clock = Clock.fixed(Instant.ofEpochMilli(1_000_000), ZoneOffset.UTC);
        SourceConfig config = new SourceConfig(props);
        TaskLoop loop =
                new TaskLoop(
                        config,
                        task,
                        C02SnapshotBoundaryReproTest::rows,
                        new RecordBuilder(
                                config,
                                SHAPE,
                                ConverterChain.builtIn(BuiltInConverters.of(config))),
                        metadata,
                        offsets,
                        RuntimeGuards.of(
                                config,
                                Validators.builtIn(),
                                metadata,
                                new FakeHistory(),
                                metadata.info(),
                                "26.8.1.1",
                                Retries.none(),
                                clock),
                        new CommittingTransactions(),
                        Retries.none(),
                        clock,
                        ms -> {},
                        new RecordedEvents());
        try {
            for (int poll = 0; poll < MAX_POLLS && !anyTileCommitted(); poll++) {
                List<SourceRecord> batch = loop.poll();
                if (batch != null) {
                    batch.forEach(
                            r -> offsets.commit(r.sourcePartition(), offset(r.sourceOffset())));
                }
            }
        } finally {
            loop.stop();
        }
        assertTrue(anyTileCommitted(), "setup: generation 1 commits a snapshot tile");
    }

    private boolean anyTileCommitted() {
        return offsets.committed.keySet().stream().anyMatch(k -> k.containsKey("u"));
    }

    private static Map<String, Object> offset(Map<String, ?> value) {
        return new HashMap<>(value);
    }

    private static ReadResult rows(ReadUnit unit) {
        List<ReadRow> rows = new ArrayList<>();
        for (int i = 0; i < ROWS_PER_READ; i++) {
            rows.add(
                    new ReadRow(
                            RowId.of(unit.partition(), 1, i),
                            unit.part().orElse(unit.partition() + "_1_1_0"),
                            List.of((long) i)));
        }
        return new ReadResult(rows, IntervalSet.empty());
    }

    private static final class CommittingTransactions implements TransactionContext {
        @Override
        public void commitTransaction() {}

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
    }

    // a fresh part of one block, with ten granules of 100 rows
    private void part(String partition, long block) {
        String name = partition + "_" + block + "_" + block + "_0";
        metadata.parts.add(new Part(name, partition, block, block, 0, 1_000, "h" + name));
        for (long k = 0; k < 10; k++) {
            metadata.marks.add(
                    new Mark(name, 100, Optional.of(List.of(Long.toString(block * 100 + k)))));
        }
    }
}
