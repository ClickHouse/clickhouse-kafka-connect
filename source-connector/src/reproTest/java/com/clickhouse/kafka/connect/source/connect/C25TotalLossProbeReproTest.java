package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.guard.TotalLossCheck;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

/**
 * C25 (probe side): the total-loss tripwire looks for committed progress only in the start entry,
 * the snapshot sweep and the slots of partitions active now, so offsets that hold only catch-up
 * round progress, or only progress of partitions that have since expired, read as "none" and the
 * connector start fails with a false IDENTITY although the offsets are intact.
 *
 * <p>Scenarios, each with records of the configured epoch at the end of the topic: (B) the offsets
 * hold the first unit of catch-up round 1 of the active partition, exactly as {@link UnitOffsets}
 * writes it, and nothing else; (C) the offsets hold the snapshot unit and a slot of partition
 * {@code 202610}, which TTL has since removed, and the only active partition {@code 202611} has no
 * progress yet.
 *
 * <p>Fails until C25 is fixed.
 */
class C25TotalLossProbeReproTest {

    private static final String TABLE = "shop.orders";
    private static final String ACTIVE = "202611";
    private static final String EXPIRED = "202610";
    private static final long EPOCH = 2;

    private final FakeOffsets offsets = new FakeOffsets();
    private final FakeMetadata metadata = new FakeMetadata();

    C25TotalLossProbeReproTest() {
        metadata.parts.add(new Part(ACTIVE + "_1_1_0", ACTIVE, 1, 1, 0, 5, "h"));
    }

    private void start() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "http://localhost:8123");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("topic", "orders");
        props.put("epoch", Long.toString(EPOCH));
        props.put("tripwire.kafka.bootstrap.servers", "kafka:9092");
        TotalLossCheck.atStart(
                new SourceConfig(props),
                Validators.builtIn(),
                metadata,
                offsets,
                topic -> topic.equals("orders") ? OptionalLong.of(EPOCH) : OptionalLong.empty(),
                pause -> {});
    }

    private static Plan plan(String partition, int sweep, long block) {
        return Plan.of(
                partition,
                sweep,
                0,
                IntervalSet.of(block),
                List.of(List.of("id", "UInt64")),
                List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                Map.of());
    }

    // every record of the unit's transaction, as the task sends them; the last one is "done"
    private void commitUnit(Plan plan, List<Plan> carriedSweep) {
        UnitOffsets unit = new UnitOffsets(TABLE, Commit.tile(plan, 0, 100), carriedSweep);
        int records = unit.recordsNeeded();
        for (int record = 0; record < records; record++) {
            @SuppressWarnings("unchecked")
            Map<String, Object> value = (Map<String, Object>) unit.offset(record, records);
            offsets.commit(unit.partition(record, records), value);
        }
    }

    @Test
    void committedCatchUpRoundProgressCountsAsCommitted() {
        Plan round = plan(ACTIVE, 1, 1);
        commitUnit(round, List.of(round));
        assertDoesNotThrow(
                this::start,
                "C25: the tripwire stops the start although catch-up round 1 of "
                        + ACTIVE
                        + " has a committed unit");
    }

    @Test
    void progressOfAnExpiredPartitionCountsAsCommitted() {
        commitUnit(plan(EXPIRED, Plan.SNAPSHOT_SWEEP, 1), List.of());
        offsets.commit(
                OffsetKeys.slot(TABLE, EXPIRED, Slots.slotOf(2)),
                OffsetCodec.encode(
                        SlotProgress.empty(EXPIRED, Slots.slotOf(2))
                                .withBlock(2, IntervalSet.empty())));
        assertDoesNotThrow(
                this::start,
                "C25: the tripwire stops the start although partition "
                        + EXPIRED
                        + " (expired since) has committed snapshot units and slot progress");
    }
}
