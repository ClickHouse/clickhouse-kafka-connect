package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The connector's plans across reconfigurations, and its check while running. */
class ConnectorPartsTest {

    private static final String TABLE = "shop.orders";

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();
    private final Map<String, String> props = props();
    private final ConnectorParts parts =
            ConnectorParts.of(new SourceConfig(props), metadata, offsets, () -> {});

    private static Map<String, String> props() {
        Map<String, String> props = new HashMap<>();
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.database", "shop");
        props.put("clickhouse.table", "orders");
        props.put("max.rows.per.transaction", "1000");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
    }

    // a fresh part of one block, with ten granules of 100 rows
    private void part(long block) {
        String name = "all_" + block + "_" + block + "_0";
        metadata.parts.add(new Part(name, "all", block, block, 0, 1_000, "h" + name));
        for (long k = 0; k < 10; k++) {
            metadata.marks.add(
                    new Mark(name, 100, Optional.of(List.of(Long.toString(block * 100 + k)))));
        }
    }

    private List<Plan> handedOut(int tasks) {
        List<Map<String, String>> configs = parts.taskConfigs(props, tasks);
        return TaskConfigs.decode(configs.get(0)).sweepPlans();
    }

    private void commitUnit(Plan plan, int unit) {
        StoredPlan stored = StoredPlan.of(plan);
        offsets.commit(
                OffsetKeys.plan(TABLE, plan.partition(), plan.sweep(), plan.index(), stored.hash()),
                OffsetCodec.encode(stored));
        offsets.commit(
                OffsetKeys.unit(TABLE, plan.partition(), plan.sweep(), plan.index(), unit),
                OffsetCodec.encode(UnitProgress.done(stored.hash(), 100)));
    }

    private void slotDelivered(long block) {
        int slot = Slots.slotOf(block);
        SlotProgress progress =
                OffsetStore.slot(offsets, TABLE, "all", slot).withBlock(block, IntervalSet.empty());
        offsets.commit(OffsetKeys.slot(TABLE, "all", slot), OffsetCodec.encode(progress));
    }

    // the old generation committed its own plan after the connector read the offsets
    @Test
    void connectorAdoptsTheCommittedPlan() {
        part(1);
        List<Plan> mine = handedOut(1);
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        Plan old =
                Plan.of(
                        "all",
                        0,
                        0,
                        IntervalSet.of(1),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 1_000)),
                        Map.of());
        assertNotEquals(List.of(old), mine);
        commitUnit(old, 0);
        assertTrue(parts.reconfigurationReason().isPresent());
        assertEquals(List.of(old), handedOut(1));
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void aClosedSetTheSlotsDeliveredIntoAsksForAReplan() {
        part(1);
        part(2);
        assertEquals(IntervalSet.parse("1-2"), handedOut(2).get(0).closedSet());
        slotDelivered(2);
        assertTrue(parts.reconfigurationReason().orElseThrow().contains("2"));
        assertEquals(IntervalSet.of(1), handedOut(2).get(0).closedSet());
        assertEquals(Optional.empty(), parts.reconfigurationReason());
    }

    @Test
    void plansCommittedAsHandedOutSettleAndAreNotReadAgain() {
        part(1);
        commitUnit(handedOut(1).get(0), 0);
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        int reads = offsets.reads;
        assertEquals(Optional.empty(), parts.reconfigurationReason());
        assertEquals(reads, offsets.reads);
    }

    // a reconfiguration for another reason must not re-plan what the old generation may commit
    @Test
    void aPlanWithNothingCommittedIsHandedOutAgain() {
        part(1);
        List<Plan> first = handedOut(1);
        part(3);
        assertEquals(first, handedOut(4));
    }
}
