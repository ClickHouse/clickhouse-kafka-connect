package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.CommittedSlices;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.plan.SweepHashes;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Reads a task's committed progress once, on its first poll, when Connect has fenced the previous
 * tasks and the offsets are final. Every unit key of every plan index of each sweep it touches is
 * probed, so a plan committed by another generation is found wherever it lies; a catch-up round has
 * one plan of fewer than 256 units.
 */
public final class OffsetStore {

    /**
     * How often an offsets read that may show part of a transaction is made before it counts, and
     * the pause between two reads: a transaction's offsets lie in several partitions of the offsets
     * topic, whose commit markers land one by one.
     */
    public static final int SETTLE_READS = 3;

    public static final long SETTLE_PAUSE_MS = 200;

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
     * The slices committed for a block that its slot entry names as being sliced by {@code
     * slicePlanHash}, with that plan: from its slice plan entry, or inline in a slice of one
     * record. Every slice key a plan may have is probed, in one read.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable, a slice is committed under another plan (I-05), or the plan is nowhere
     */
    public static CommittedSlices committedSlices(
            OffsetStorageReader reader,
            String table,
            String partition,
            int slot,
            long block,
            String slicePlanHash) {
        Map<String, Object> planKey =
                OffsetKeys.slicePlan(table, partition, slot, block, slicePlanHash);
        List<Map<String, Object>> keys = new ArrayList<>();
        keys.add(planKey);
        for (int slice = 0; slice < Plan.MAX_UNITS; slice++) {
            keys.add(OffsetKeys.slice(table, partition, slot, block, slice));
        }
        Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
        Optional<StoredPlan> plan =
                Optional.ofNullable(found.get(planKey))
                        .map(value -> OffsetCodec.decodeSlicePlan(planKey, value));
        IntervalSet.Builder done = IntervalSet.builder();
        for (int slice = 0; slice < Plan.MAX_UNITS; slice++) {
            Map<String, Object> key = keys.get(slice + 1);
            Map<String, Object> value = found.get(key);
            if (value == null) {
                continue;
            }
            OffsetCodec.DecodedSlice decoded = OffsetCodec.decodeSlice(key, value);
            if (!decoded.slice().slicePlanHash().equals(slicePlanHash)) {
                throw new IdentityConflictException(
                        "key slices of block "
                                + block
                                + " of partition "
                                + partition
                                + " disagree on their plan: slice "
                                + slice
                                + " was committed under "
                                + decoded.slice().slicePlanHash()
                                + ", the slot entry names "
                                + slicePlanHash);
            }
            if (plan.isEmpty()) {
                plan = decoded.inlinePlan();
            }
            done.add(slice, slice);
        }
        if (plan.isEmpty()) {
            throw new IdentityConflictException(
                    "block "
                            + block
                            + " of partition "
                            + partition
                            + " is being sliced by plan "
                            + slicePlanHash
                            + ", which no committed offset holds");
        }
        try {
            return CommittedSlices.of(plan.get().plan(), slicePlanHash, done.build());
        } catch (IllegalArgumentException e) {
            throw new IdentityConflictException(
                    "slices of block "
                            + block
                            + " of partition "
                            + partition
                            + ": "
                            + e.getMessage(),
                    e);
        }
    }

    /**
     * Whether a sweep named by a sweep entry is committed whole: the entry names exactly these
     * plans, and every plan entry is committed. Then any unit of it may commit without carrying
     * them.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an entry is
     *     unreadable
     */
    public static boolean sweepCommitted(
            OffsetStorageReader reader, String table, SweepHashes sweep) {
        Optional<List<String>> named = sweepEntry(reader, table, sweep.partition(), sweep.sweep());
        return named.isPresent()
                && named.get().equals(sweep.hashes())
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
        for (int unit = 0; unit < Plan.unitsToProbe(sweep); unit++) {
            keys.add(OffsetKeys.unit(table, partition, sweep, 0, unit));
        }
        return !committed(reader, keys).isEmpty();
    }

    /**
     * The catch-up rounds among {@code candidates} (sweeps by partition) whose sweep entry is
     * committed, by partition: a round's first committed unit carries its entry, so one key per
     * round tells whether it has committed units.
     */
    public static Map<String, List<Integer>> committedRounds(
            OffsetStorageReader reader, String table, Map<String, List<Integer>> candidates) {
        List<Map<String, Object>> keys = new ArrayList<>();
        candidates.forEach(
                (partition, sweeps) -> {
                    for (int sweep : sweeps) {
                        keys.add(OffsetKeys.sweep(table, partition, sweep));
                    }
                });
        Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
        Map<String, List<Integer>> rounds = new TreeMap<>();
        for (Map<String, Object> key : keys) {
            if (found.containsKey(key)) {
                rounds.computeIfAbsent((String) key.get("p"), p -> new ArrayList<>())
                        .add(Math.toIntExact((Long) key.get("sw")));
            }
        }
        return rounds;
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

    private static boolean planEntriesCommitted(
            OffsetStorageReader reader, String table, SweepHashes sweep) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int index = 0; index < sweep.hashes().size(); index++) {
            keys.add(
                    OffsetKeys.plan(
                            table,
                            sweep.partition(),
                            sweep.sweep(),
                            index,
                            sweep.hashes().get(index)));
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

    /**
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable, or a committed partial value says a transaction ended mid-unit
     */
    public static OffsetsView read(
            OffsetStorageReader reader, String table, TaskAssignment assignment) {
        Set<UnitRef> done = new HashSet<>();
        List<String> mismatches = new ArrayList<>();
        Set<String> wholeSweeps = new HashSet<>();
        Set<String> startedSweeps = new HashSet<>();
        for (SweepHashes sweep : assignment.sweeps()) {
            Optional<List<String>> named =
                    sweepEntry(reader, table, sweep.partition(), sweep.sweep());
            if (named.isPresent() && !named.get().equals(sweep.hashes())) {
                mismatches.add(
                        "the sweep entry of partition "
                                + sweep.partition()
                                + " sweep "
                                + sweep.sweep()
                                + " names plans "
                                + named.get()
                                + ", this task's are "
                                + sweep.hashes());
            } else if (named.isPresent() && planEntriesCommitted(reader, table, sweep)) {
                wholeSweeps.add(OffsetsView.sweepId(sweep.partition(), sweep.sweep()));
            }
            Map<Integer, Plan> held = new HashMap<>();
            for (Plan plan : assignment.heldPlans()) {
                if (plan.partition().equals(sweep.partition()) && plan.sweep() == sweep.sweep()) {
                    held.put(plan.index(), plan);
                }
            }
            // every plan index of the sweep: another plan's commits matter as much as our own
            for (int index = 0; index < Plan.plansToProbe(sweep.sweep()); index++) {
                if (readPlanIndex(reader, table, sweep, index, held.get(index), done, mismatches)) {
                    startedSweeps.add(OffsetsView.sweepId(sweep.partition(), sweep.sweep()));
                }
            }
        }
        return new OffsetsView(done, mismatches, wholeSweeps, startedSweeps);
    }

    // A committed unit must be of the plan the sweep names at its index; only a held plan's units
    // are this task's to skip. Returns whether a unit is committed under the plan named.
    private static boolean readPlanIndex(
            OffsetStorageReader reader,
            String table,
            SweepHashes sweep,
            int index,
            Plan held,
            Set<UnitRef> done,
            List<String> mismatches) {
        String hash = index < sweep.hashes().size() ? sweep.hashes().get(index) : null;
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int unit = 0; unit < Plan.unitsToProbe(sweep.sweep()); unit++) {
            keys.add(OffsetKeys.unit(table, sweep.partition(), sweep.sweep(), index, unit));
        }
        Map<Map<String, Object>, Map<String, Object>> found = committed(reader, keys);
        boolean started = false;
        for (int unit = 0; unit < keys.size(); unit++) {
            Map<String, Object> value = found.get(keys.get(unit));
            if (value == null) {
                continue;
            }
            String committed = OffsetCodec.decodeUnit(keys.get(unit), value).unit().planHash();
            started |= committed.equals(hash);
            if (!committed.equals(hash) || (held != null && unit >= held.units().size())) {
                mismatches.add(
                        "unit "
                                + unit
                                + " of plan "
                                + index
                                + " of partition "
                                + sweep.partition()
                                + " sweep "
                                + sweep.sweep()
                                + " was committed under plan "
                                + committed
                                + ", this task's is "
                                + hash);
            } else if (held != null) {
                done.add(new UnitRef(held, unit));
            }
        }
        return started;
    }
}
