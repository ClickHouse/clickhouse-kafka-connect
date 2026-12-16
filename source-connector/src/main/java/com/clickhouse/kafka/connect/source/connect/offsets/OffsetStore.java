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
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Reads a task's committed progress once, on its first poll, when Connect has fenced the previous
 * tasks and the offsets are final. Every unit key of every plan index of each sweep it touches is
 * probed, so a plan committed by another generation is found wherever it lies.
 */
public final class OffsetStore {

    private OffsetStore() {}

    /**
     * The committed offsets of {@code keys}, in one read; a key without one is absent. Connect's
     * reader returns every key it was asked for, with a null value when nothing is committed
     * (connect-runtime 3.9.1, {@code OffsetStorageReaderImpl.offsets}), so its map is never read
     * any other way.
     */
    public static Map<Map<String, Object>, Map<String, Object>> committed(
            OffsetStorageReader reader, List<Map<String, Object>> keys) {
        Map<Map<String, Object>, Map<String, Object>> committed = new HashMap<>();
        reader.offsets(keys)
                .forEach(
                        (key, value) -> {
                            if (value != null) {
                                committed.put(key, value);
                            }
                        });
        return committed;
    }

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
        Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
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
     * Whether a sweep of several plans is committed whole: its sweep entry names exactly these
     * plans, and every plan entry is committed. Then any unit of it may commit without carrying
     * them.
     *
     * @param sweep every plan of one partition's sweep, by plan index
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an entry is
     *     unreadable
     */
    public static boolean sweepCommitted(
            OffsetStorageReader reader, String table, List<Plan> sweep) {
        Optional<List<String>> named = sweepEntry(reader, table, sweep.get(0));
        return named.isPresent()
                && named.get().equals(hashes(sweep))
                && planEntriesCommitted(reader, table, sweep);
    }

    /**
     * Whether any unit of a partition's sweep is committed: a sweep of one plan commits units of
     * plan 0, a sweep of several commits its sweep entry with its first unit.
     */
    public static boolean anyCommitted(
            OffsetStorageReader reader, String table, String partition, int sweep) {
        List<Map<String, Object>> keys = new ArrayList<>();
        keys.add(OffsetKeys.sweep(table, partition, sweep));
        for (int unit = 0; unit < Plan.MAX_UNITS; unit++) {
            keys.add(OffsetKeys.unit(table, partition, sweep, 0, unit));
        }
        return !committed(reader, keys).isEmpty();
    }

    /**
     * The plan hashes a partition's sweep entry names, if one is committed.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if it is
     *     unreadable
     */
    public static Optional<List<String>> sweepEntry(
            OffsetStorageReader reader, String table, String partition, int sweep) {
        Map<String, Object> key = OffsetKeys.sweep(table, partition, sweep);
        Map<String, Object> value = reader.offset(key);
        return value == null ? Optional.empty() : Optional.of(OffsetCodec.decodeSweep(key, value));
    }

    private static Optional<List<String>> sweepEntry(
            OffsetStorageReader reader, String table, Plan plan) {
        return sweepEntry(reader, table, plan.partition(), plan.sweep());
    }

    private static boolean planEntriesCommitted(
            OffsetStorageReader reader, String table, List<Plan> sweep) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (Plan plan : sweep) {
            keys.add(
                    OffsetKeys.plan(
                            table,
                            plan.partition(),
                            plan.sweep(),
                            plan.index(),
                            StoredPlan.of(plan).hash()));
        }
        Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
        for (Map<String, Object> key : keys) {
            Map<String, Object> value = found.get(key);
            if (value == null) {
                return false;
            }
            OffsetCodec.decodePlan(key, value);
        }
        return true;
    }

    private static List<String> hashes(List<Plan> plans) {
        List<String> hashes = new ArrayList<>();
        for (Plan plan : plans) {
            hashes.add(StoredPlan.of(plan).hash());
        }
        return hashes;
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
        Set<String> wholeSweeps = new HashSet<>();
        for (Map<Integer, Plan> sweep : sweeps.values()) {
            Plan any = sweep.values().iterator().next();
            List<Plan> plans = new ArrayList<>(new TreeMap<>(sweep).values());
            Optional<List<String>> named = sweepEntry(reader, table, any);
            if (named.isPresent() && !named.get().equals(hashes(plans))) {
                mismatches.add(
                        "the sweep entry of partition "
                                + any.partition()
                                + " sweep "
                                + any.sweep()
                                + " names plans "
                                + named.get()
                                + ", this task's are "
                                + hashes(plans));
            } else if (named.isPresent() && planEntriesCommitted(reader, table, plans)) {
                wholeSweeps.add(OffsetsView.sweepId(any.partition(), any.sweep()));
            }
            // every plan index of the sweep: another plan's commits matter as much as our own
            for (int index = 0; index < Plan.MAX_PLANS_PER_SWEEP; index++) {
                Plan plan = sweep.get(index);
                String hash = plan == null ? null : StoredPlan.of(plan).hash();
                List<Map<String, Object>> keys = new ArrayList<>();
                for (int unit = 0; unit < Plan.MAX_UNITS; unit++) {
                    keys.add(OffsetKeys.unit(table, any.partition(), any.sweep(), index, unit));
                }
                Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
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
        return new OffsetsView(done, mismatches, wholeSweeps);
    }
}
