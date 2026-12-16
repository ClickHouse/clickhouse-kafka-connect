package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Reads a task's committed progress once, on its first poll, when Connect has fenced the previous
 * tasks and the offsets are final. Every unit key of every plan index of each sweep it touches is
 * probed, so a plan committed by another generation is found wherever it lies.
 */
public final class OffsetStore {

    private OffsetStore() {}

    /** A slot's committed progress in a partition, or its empty progress if none is committed. */
    public static SlotProgress slot(
            OffsetStorageReader reader, String table, String partition, int slot) {
        Map<String, Object> key = OffsetKeys.slot(table, partition, slot);
        Map<String, Object> value = reader.offset(key);
        return value == null
                ? SlotProgress.empty(partition, slot)
                : OffsetCodec.decodeSlot(key, value);
    }

    /** Every slot's committed progress in a partition, by slot, read in one call. */
    public static List<SlotProgress> slots(
            OffsetStorageReader reader, String table, String partition) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            keys.add(OffsetKeys.slot(table, partition, slot));
        }
        Map<Map<String, Object>, Map<String, Object>> found = reader.offsets(keys);
        List<SlotProgress> slots = new ArrayList<>();
        for (int slot = 0; slot < Slots.COUNT; slot++) {
            Map<String, Object> value = found.get(keys.get(slot));
            slots.add(
                    value == null
                            ? SlotProgress.empty(partition, slot)
                            : OffsetCodec.decodeSlot(keys.get(slot), value));
        }
        return slots;
    }

    /**
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable, or a committed partial value says a transaction ended mid-unit
     */
    public static OffsetsView read(
            OffsetStorageReader reader, String table, TaskAssignment assignment) {
        Map<String, Map<Integer, Plan>> sweeps = new LinkedHashMap<>();
        for (Plan plan : assignment.sweepPlans()) {
            sweeps.computeIfAbsent(plan.partition() + "/" + plan.sweep(), k -> new HashMap<>())
                    .put(plan.index(), plan);
        }
        Set<UnitRef> done = new HashSet<>();
        List<String> mismatches = new ArrayList<>();
        for (Map<Integer, Plan> sweep : sweeps.values()) {
            Plan any = sweep.values().iterator().next();
            // every plan index of the sweep: another plan's commits matter as much as our own
            for (int index = 0; index < Plan.MAX_PLANS_PER_SWEEP; index++) {
                Plan plan = sweep.get(index);
                String hash = plan == null ? null : StoredPlan.of(plan).hash();
                List<Map<String, Object>> keys = new ArrayList<>();
                for (int unit = 0; unit < Plan.MAX_UNITS; unit++) {
                    keys.add(OffsetKeys.unit(table, any.partition(), any.sweep(), index, unit));
                }
                Map<Map<String, Object>, Map<String, Object>> found = reader.offsets(keys);
                for (int unit = 0; unit < keys.size(); unit++) {
                    Map<String, Object> value = found.get(keys.get(unit));
                    if (value == null) {
                        continue;
                    }
                    String committed =
                            OffsetCodec.decodeUnit(keys.get(unit), value).unit().planHash();
                    if (!committed.equals(hash) || unit >= plan.units().size()) {
                        mismatches.add(
                                "unit "
                                        + unit
                                        + " of plan "
                                        + index
                                        + " of partition "
                                        + any.partition()
                                        + " sweep "
                                        + any.sweep()
                                        + " was committed under plan "
                                        + committed
                                        + ", this task's is "
                                        + hash);
                    } else {
                        done.add(new UnitRef(plan, unit));
                    }
                }
            }
        }
        return new OffsetsView(done, mismatches);
    }
}
