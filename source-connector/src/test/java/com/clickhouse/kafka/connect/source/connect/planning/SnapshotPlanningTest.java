package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class SnapshotPlanningTest {

    private static final String TABLE = "shop.orders";

    private final FakeMetadata metadata = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();

    private void part(String partition, long min, long max, int level) {
        String name = partition + "_" + min + "_" + max + "_" + level;
        metadata.parts.add(new Part(name, partition, min, max, level, 100, "h" + name));
        metadata.marks.add(new Mark(name, 100, Optional.of(List.of(Long.toString(min)))));
    }

    private void delivered(String partition, long... blocks) {
        for (long block : blocks) {
            int slot = Slots.slotOf(block);
            SlotProgress progress =
                    OffsetStore.slot(offsets, TABLE, partition, slot)
                            .withBlock(block, IntervalSet.empty());
            offsets.commit(OffsetKeys.slot(TABLE, partition, slot), OffsetCodec.encode(progress));
        }
    }

    private final Map<String, IntervalSet> rounds = new HashMap<>();

    private List<Plan> plans() {
        return new SnapshotPlanning(
                        metadata,
                        new PlanAdoption(TABLE, offsets, ms -> {}),
                        Validators.builtIn(),
                        1_000,
                        partition -> OffsetStore.slots(offsets, TABLE, partition),
                        partition -> Optional.empty(),
                        partition -> rounds.getOrDefault(partition, IntervalSet.empty()))
                .plans();
    }

    // a partition that never committed its snapshot plans one again, but its rounds' blocks are
    // the rounds'
    @Test
    void aSnapshotPlannedAgainLeavesOutTheRoundsBlocks() {
        part("a", 1, 10, 1);
        part("a", 11, 20, 1);
        rounds.put("a", IntervalSet.range(11, 20));
        assertEquals(
                List.of(IntervalSet.range(1, 10)),
                plans().stream().map(Plan::closedSet).collect(Collectors.toList()));
    }

    // a partition planned again before any tile committed: the slots kept delivering meanwhile
    @Test
    void aReplanSubtractsBlocksTheSlotsDelivered() {
        part("a", 1, 10, 1);
        part("a", 11, 11, 0);
        part("a", 12, 12, 0);
        delivered("a", 11);
        List<Plan> plans = plans();
        assertEquals(1, plans.size());
        assertEquals(IntervalSet.parse("1-10,12"), plans.get(0).closedSet());
    }

    @Test
    void aPartitionTheSlotsDeliveredWholeGetsNoPlan() {
        part("a", 1, 10, 1);
        part("b", 20, 21, 1);
        delivered("b", 20, 21);
        assertEquals(
                List.of("a"), plans().stream().map(Plan::partition).collect(Collectors.toList()));
    }
}
