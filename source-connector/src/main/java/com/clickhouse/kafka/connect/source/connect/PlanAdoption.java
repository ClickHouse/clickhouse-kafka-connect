package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.clickhouse.kafka.connect.source.util.Sleeper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Finds the plans a sweep already committed, so the connector keeps them instead of planning again
 * (a committed plan is frozen). A sweep of several plans is named whole by its sweep entry, which
 * its first committed unit carried with every plan entry. A sweep of one plan is found by probing
 * its unit keys, as Connect can't list offsets.
 *
 * <p>The connector reads before Connect fences the tasks, and a transaction's offsets lie in
 * several partitions of the offsets topic, so one read may show part of a transaction. What it
 * finds is a hint; the tasks check their plans again after fencing.
 */
final class PlanAdoption {

    static final int SETTLE_READS = 3;
    static final long SETTLE_PAUSE_MS = 200;

    private final String table;
    private final OffsetStorageReader offsets;
    private final Sleeper sleeper;

    /**
     * @param sleeper waits between two reads of an unsettled sweep
     */
    PlanAdoption(String table, OffsetStorageReader offsets, Sleeper sleeper) {
        this.table = table;
        this.offsets = offsets;
        this.sleeper = sleeper;
    }

    /**
     * The committed plans of a partition's sweep, by plan index, or empty when none is committed.
     * An unsettled sweep is read again a few times first.
     *
     * @throws IdentityConflictException if the sweep stays unsettled, so its committed units can't
     *     be matched to every plan of the sweep, or two plans are committed for one plan index
     * @throws ConnectException if the thread is interrupted while it waits to read again; the
     *     interrupt flag stays set
     */
    Optional<List<Plan>> committed(String partition, int sweep) {
        CommittedSweep read = read(partition, sweep);
        for (int reads = 1; read.isUnsettled() && reads < SETTLE_READS; reads++) {
            try {
                sleeper.sleep(SETTLE_PAUSE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConnectException(
                        "interrupted while partition "
                                + partition
                                + " sweep "
                                + sweep
                                + " was read again to settle: "
                                + read.why(),
                        e);
            }
            read = read(partition, sweep);
        }
        if (read.isUnsettled()) {
            throw new IdentityConflictException(
                    "partition "
                            + partition
                            + " sweep "
                            + sweep
                            + " can't be adopted: "
                            + read.why()
                            + "; the offsets were edited or written by an older version");
        }
        return read.plans();
    }

    /**
     * One read of a partition's sweep.
     *
     * @throws IdentityConflictException if an offset is unreadable or two plans are committed for
     *     one plan index
     */
    CommittedSweep read(String partition, int sweep) {
        return read(partition, sweep, Plan.plansToProbe(sweep));
    }

    /**
     * One read for the check while running, which repeats every few seconds: the sweep entry and
     * the units of plan 0 only. A unit of a later plan is committed only with or after its sweep
     * entry, so what this misses is a torn read or offsets {@link #committed} refuses at the next
     * {@code taskConfigs()}.
     *
     * @throws IdentityConflictException as {@link #read}
     */
    CommittedSweep readForCheck(String partition, int sweep) {
        return read(partition, sweep, 1);
    }

    /**
     * Whether any unit of a partition's sweep is committed, as a slot task probes it.
     *
     * @see OffsetStore#anyCommitted
     */
    boolean anyCommitted(String partition, int sweep) {
        return OffsetStore.anyCommitted(offsets, table, partition, sweep);
    }

    /**
     * The units of a committed plan whose done value is committed under its hash: nobody reads them
     * again.
     *
     * @throws IdentityConflictException if an offset is unreadable
     */
    Set<UnitRef> doneUnits(Plan plan) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int unit = 0; unit < plan.units().size(); unit++) {
            keys.add(OffsetKeys.unit(table, plan.partition(), plan.sweep(), plan.index(), unit));
        }
        Map<Map<String, Object>, Map<String, Object>> found = OffsetStore.committed(offsets, keys);
        String hash = StoredPlan.of(plan).hash();
        Set<UnitRef> done = new HashSet<>();
        for (int unit = 0; unit < keys.size(); unit++) {
            Map<String, Object> value = found.get(keys.get(unit));
            if (value != null
                    && OffsetCodec.decodeUnit(keys.get(unit), value)
                            .unit()
                            .planHash()
                            .equals(hash)) {
                done.add(new UnitRef(plan, unit));
            }
        }
        return done;
    }

    /**
     * The catch-up rounds among {@code candidates} with committed units.
     *
     * @see OffsetStore#committedRounds
     */
    Map<String, List<Integer>> committedRounds(Map<String, List<Integer>> candidates) {
        return OffsetStore.committedRounds(offsets, table, candidates);
    }

    private CommittedSweep read(String partition, int sweep, int probedPlans) {
        Optional<List<String>> named = OffsetStore.sweepEntry(offsets, table, partition, sweep);
        if (named.isPresent()) {
            return namedPlans(partition, sweep, named.get());
        }
        Map<String, StoredPlan> inline = new HashMap<>();
        Map<Integer, String> hashes = committedHashes(partition, sweep, probedPlans, inline);
        if (hashes.isEmpty()) {
            return CommittedSweep.none();
        }
        if (!hashes.keySet().equals(Set.of(0))) {
            return CommittedSweep.unsettled(
                    "plans " + hashes.keySet() + " have committed units but no sweep entry");
        }
        Optional<StoredPlan> plan =
                Optional.ofNullable(inline.get(hashes.get(0)))
                        .or(() -> planEntry(partition, sweep, 0, hashes.get(0)));
        if (plan.isEmpty()) {
            return CommittedSweep.unsettled(
                    "a unit of plan " + hashes.get(0) + " has no plan entry");
        }
        if (!coversTheWholeKey(plan.get().plan())) {
            return CommittedSweep.unsettled(
                    "plan 0 doesn't cover the whole key and its edge values, and no sweep entry"
                            + " names the others");
        }
        return CommittedSweep.plans(List.of(plan.get().plan()));
    }

    private CommittedSweep namedPlans(String partition, int sweep, List<String> hashes) {
        List<Plan> plans = new ArrayList<>();
        for (int index = 0; index < hashes.size(); index++) {
            Optional<StoredPlan> plan = planEntry(partition, sweep, index, hashes.get(index));
            if (plan.isEmpty()) {
                return CommittedSweep.unsettled(
                        "its sweep entry names plan " + hashes.get(index) + ", not visible yet");
            }
            plans.add(plan.get().plan());
        }
        return CommittedSweep.plans(plans);
    }

    // the plan hash every committed unit of each plan index was committed under; a unit of one
    // record carried its plan inline, checked against its hash as it's decoded
    private Map<Integer, String> committedHashes(
            String partition, int sweep, int probedPlans, Map<String, StoredPlan> inline) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int index = 0; index < probedPlans; index++) {
            for (int unit = 0; unit < Plan.unitsToProbe(sweep); unit++) {
                keys.add(OffsetKeys.unit(table, partition, sweep, index, unit));
            }
        }
        Map<Map<String, Object>, Map<String, Object>> found = OffsetStore.committed(offsets, keys);
        Map<Integer, String> hashes = new TreeMap<>();
        for (Map<String, Object> key : keys) {
            Map<String, Object> value = found.get(key);
            if (value == null) {
                continue;
            }
            int index = Math.toIntExact((Long) key.get("pi"));
            OffsetCodec.DecodedUnit unit = OffsetCodec.decodeUnit(key, value);
            String hash = unit.unit().planHash();
            unit.inlinePlan().ifPresent(plan -> inline.put(hash, plan));
            String other = hashes.putIfAbsent(index, hash);
            if (other != null && !other.equals(hash)) {
                throw new IdentityConflictException(
                        "two committed plans for partition "
                                + partition
                                + " sweep "
                                + sweep
                                + " plan "
                                + index
                                + ": "
                                + other
                                + " and "
                                + hash);
            }
        }
        return hashes;
    }

    private Optional<StoredPlan> planEntry(String partition, int sweep, int index, String hash) {
        Map<String, Object> key = OffsetKeys.plan(table, partition, sweep, index, hash);
        Map<String, Object> value = offsets.offset(key);
        return value == null ? Optional.empty() : Optional.of(OffsetCodec.decodePlan(key, value));
    }

    // The range units, in plan order, must run from an open start to an open end without a gap,
    // and the plan must hold the edge units its key needs: the planner may have put those alone
    // into a later plan, which a torn read doesn't show.
    private static boolean coversTheWholeKey(Plan plan) {
        List<String> edges = new ArrayList<>();
        for (PlanUnit unit : plan.units()) {
            unit.extraPredicate().ifPresent(edges::add);
        }
        return edges.equals(TilePlanner.edgePredicates(plan.keyColumns())) && rangesCover(plan);
    }

    private static boolean rangesCover(Plan plan) {
        Optional<List<String>> reached = Optional.empty();
        boolean first = true;
        for (PlanUnit unit : plan.units()) {
            if (unit.extraPredicate().isPresent()) {
                continue;
            }
            KeyRange range = unit.range();
            if (first ? range.lower().isPresent() : !range.lower().equals(reached)) {
                return false;
            }
            first = false;
            if (range.upper().isEmpty()) {
                return unit == lastRangeUnit(plan);
            }
            reached = range.upper();
        }
        return false;
    }

    private static PlanUnit lastRangeUnit(Plan plan) {
        PlanUnit last = null;
        for (PlanUnit unit : plan.units()) {
            if (unit.extraPredicate().isEmpty()) {
                last = unit;
            }
        }
        return last;
    }
}
