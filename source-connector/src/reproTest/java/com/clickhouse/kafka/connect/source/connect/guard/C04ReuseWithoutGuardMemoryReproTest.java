package com.clickhouse.kafka.connect.source.connect.guard;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.clickhouse.Retries;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.FakeHistory;
import com.clickhouse.kafka.connect.source.error.ReusedBlockNumberException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * C04: on plain MergeTree, a block number reused after its part was lost, and merged before any
 * guard cycle sees the new part as inserted, is never sent when the reuse guard has no memory of
 * the state before the loss.
 *
 * <p>Scenario: slot 5 delivered {@code all_5_5_0} and keeps its fingerprint. The server restarts
 * and loses that part; the next insert gets block 5 again and a merge folds it into {@code
 * all_4_5_1}. The part log shows the second {@code NewPart all_5_5_0}. (a) A new task starts: it
 * has no orphan set and no earlier uptime. (b) A running task's restart cycle reads the part log
 * before it is flushed, and the next cycle no longer passes the fingerprints from before the
 * restart. In both cases {@link RuntimeGuards} accepts the cycle and block 5's new rows are lost.
 *
 * <p>Fails until C04 is fixed.
 */
class C04ReuseWithoutGuardMemoryReproTest {

    private static final String P = "all";
    private static final long BLOCK = 5;
    private static final String READ = "all_5_5_0";

    private static final SourceConfig CONFIG =
            new SourceConfig(
                    Map.of(
                            "clickhouse.url", "http://localhost:8123",
                            "clickhouse.database", "shop",
                            "clickhouse.table", "orders",
                            "topic", "orders"));

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeHistory history = new FakeHistory();
    private long now = 1_000_000_000L;

    private final Clock clock =
            new Clock() {
                @Override
                public ZoneOffset getZone() {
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

    // slot 5 read block 5 from its part as inserted, with hash h5 (what its committed value holds)
    private static SlotProgress delivered() {
        Part read = new Part(READ, P, BLOCK, BLOCK, 0, 2, "h5");
        return SlotProgress.empty(P, Slots.slotOf(BLOCK))
                .withBlock(BLOCK, IntervalSet.empty())
                .withFingerprint(read, List.of(read));
    }

    private RuntimeGuards guards() {
        return RuntimeGuards.of(
                CONFIG,
                Validators.builtIn(),
                metadata,
                history,
                metadata.info(),
                "26.8.1.1",
                Retries.none(),
                clock);
    }

    // after the loss: the reused block 5 merged with block 4, holding the new insert's rows
    private void reusedAndMerged() {
        metadata.parts.clear();
        metadata.parts.add(new Part("all_4_5_1", P, 4, 5, 1, 4, "m"));
        metadata.blockRows.put(P + "/" + BLOCK, 2L);
    }

    @Test
    void aNewTaskStopsOnAReusedBlockMergedBeforeItsFirstCycle() {
        SlotProgress slot = delivered();
        // the server restarted 300 s ago: the part log has the first insert of all_5_5_0 (before
        // the restart) and the second one (after it)
        history.uptime = 300;
        history.partEvents.add(new PartEvent(READ, PartEvent.Type.NEW_PART, 2, 420));
        history.partEvents.add(new PartEvent(READ, PartEvent.Type.NEW_PART, 2, 120));
        reusedAndMerged();
        RuntimeGuards guards = guards();
        assertThrows(
                ReusedBlockNumberException.class,
                () -> guards.check(parts -> List.of(slot), List.of()),
                "C04: a new task accepted block 5 given to a new insert and merged into all_4_5_1"
                        + " although the part log shows all_5_5_0 created again after the restart;"
                        + " its rows are never sent");
    }

    @Test
    void aRunningTaskStopsWhenThePartLogIsFlushedAfterTheRestartCycle() {
        SlotProgress slot = delivered();
        Part read = new Part(READ, P, BLOCK, BLOCK, 0, 2, "h5");
        metadata.parts.add(read);
        RuntimeGuards guards = guards();
        assertDoesNotThrow(() -> guards.check(parts -> List.of(slot), List.of()));
        // the server restarts and loses all_5_5_0; block 5 is reused and merged at once, but the
        // restart cycle runs before the part log is flushed (every 7.5 s)
        history.uptime = 3;
        reusedAndMerged();
        now += RuntimeGuards.MIN_INTERVAL_MS;
        assertDoesNotThrow(() -> guards.check(parts -> List.of(slot), List.of()));
        // the next cycle: the second NewPart all_5_5_0 is in the part log now
        history.uptime = 8;
        history.partEvents.add(new PartEvent(READ, PartEvent.Type.NEW_PART, 2, 6));
        now += RuntimeGuards.MIN_INTERVAL_MS;
        assertThrows(
                ReusedBlockNumberException.class,
                () -> guards.check(parts -> List.of(slot), List.of()),
                "C04: the cycle after the restart cycle no longer passed the fingerprints from"
                        + " before the restart, so the part log's second NewPart all_5_5_0 was"
                        + " ignored and block 5's new rows are never sent");
    }
}
