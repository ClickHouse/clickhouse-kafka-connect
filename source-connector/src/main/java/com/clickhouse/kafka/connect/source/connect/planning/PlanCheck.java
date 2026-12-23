package com.clickhouse.kafka.connect.source.connect.planning;

import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.CatchUpPlanner;
import com.clickhouse.kafka.connect.source.plan.ClosedSet;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * The plans one {@code taskConfigs()} handed out, checked against the offsets while the tasks run
 * (hld-v4 §6 D2). A task whose plans are stale sends nothing and waits; this check finds why, so
 * the connector can plan again: a sweep committed under other plans is adopted, a closed set some
 * slot delivered into is planned again without those blocks, and an active partition no plan was
 * handed out for but whose snapshot has committed units is adopted (a slot task holds back on it,
 * see {@code connect.ClosedSetCheck.unknownSweeps}). A sweep once seen committed as handed out
 * can't change any more (a committed plan is frozen) and isn't read again. A sweep that shows
 * nothing committed is probed at checks 0, 1, 3, 7, … and then every {@link #MAX_PROBE_GAP_CHECKS}:
 * its tiles may all be empty, so it may never commit, and the old generation that makes it stale
 * commits early.
 */
final class PlanCheck {

    /** The active parts are read from ClickHouse once per this many checks only. */
    static final int ACTIVE_PARTS_EVERY_CHECKS = 12;

    /** The longest gap, in checks, between two probes of a sweep that shows nothing committed. */
    static final int MAX_PROBE_GAP_CHECKS = 12;

    private final Map<String, List<Plan>> handedOut;
    private final PlanAdoption adoption;
    private final Function<String, List<SlotProgress>> delivered;
    private final Supplier<List<Part>> activeParts;
    private final boolean checksSnapshot;
    private final Map<String, List<Integer>> rounds;
    private final Set<String> settled = ConcurrentHashMap.newKeySet();
    private final Map<String, Probe> probes = new ConcurrentHashMap<>();
    private final AtomicInteger checks = new AtomicInteger();

    /**
     * @param plans every plan handed out, of every sweep
     * @param delivered every slot's committed progress in a partition; none without slots
     * @param activeParts the table's active parts, for the partitions tasks check for a committed
     *     snapshot or catch-up round their config lacks; none when no task has slots
     * @param checksSnapshot whether slot tasks check for a snapshot their config lacks: only when
     *     tiles and slots run together
     */
    PlanCheck(
            List<Plan> plans,
            PlanAdoption adoption,
            Function<String, List<SlotProgress>> delivered,
            Supplier<List<Part>> activeParts,
            boolean checksSnapshot) {
        Map<String, List<Plan>> sweeps = new LinkedHashMap<>();
        for (Plan plan : plans) {
            sweeps.computeIfAbsent(id(plan.partition(), plan.sweep()), k -> new ArrayList<>())
                    .add(plan);
        }
        sweeps.replaceAll((id, sweep) -> List.copyOf(sweep));
        this.handedOut = Map.copyOf(sweeps);
        this.adoption = adoption;
        this.delivered = delivered;
        this.activeParts = activeParts;
        this.checksSnapshot = checksSnapshot;
        this.rounds = TaskAssignment.roundsOf(plans);
    }

    /** Every catch-up round's plan handed out, by partition and sweep. */
    List<Plan> handedOutRounds() {
        List<Plan> rounds = new ArrayList<>();
        handedOut.values().stream()
                .filter(plans -> Plan.isRound(plans.get(0).sweep()))
                .forEach(rounds::addAll);
        rounds.sort(Comparator.comparing(Plan::partition).thenComparingInt(Plan::sweep));
        return rounds;
    }

    /** The plans handed out for a partition's sweep, by plan index, if any. */
    Optional<List<Plan>> handedOut(String partition, int sweep) {
        return Optional.ofNullable(handedOut.get(id(partition, sweep)));
    }

    /**
     * Why the tasks need new configs, if they do. Reads the offsets, and the table's active parts
     * once per {@link #ACTIVE_PARTS_EVERY_CHECKS} calls.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable or a sweep has two committed plans; the tasks stop on it themselves
     * @throws ConnectException if the active parts can't be read; the next check tries again
     */
    Optional<String> reconfigurationReason() {
        int check = checks.getAndIncrement();
        for (Map.Entry<String, List<Plan>> e : handedOut.entrySet()) {
            Probe probe = probes.computeIfAbsent(e.getKey(), id -> new Probe());
            if (settled.contains(e.getKey()) || check < probe.due) {
                continue;
            }
            Optional<String> reason = reason(e.getKey(), e.getValue());
            if (reason.isPresent()) {
                return reason;
            }
            probe.backOff(check);
        }
        if (check % ACTIVE_PARTS_EVERY_CHECKS == 0) {
            return unknownSweeps();
        }
        return Optional.empty();
    }

    // the same probes as a task's after fencing, so the check resolves what holds it back
    private Optional<String> unknownSweeps() {
        List<Part> parts = readActiveParts();
        Map<String, List<Integer>> rounds =
                adoption.committedRounds(CatchUpPlanner.roundsNotHandedOut(this.rounds, parts));
        if (!rounds.isEmpty()) {
            return Optional.of(
                    "catch-up rounds " + rounds + " have committed units but weren't handed out");
        }
        if (!checksSnapshot) {
            return Optional.empty();
        }
        Set<String> partitions = new TreeSet<>();
        for (Part part : parts) {
            partitions.add(part.partitionId());
        }
        partitions.removeIf(p -> handedOut(p, Plan.SNAPSHOT_SWEEP).isPresent());
        List<String> committed = new ArrayList<>();
        for (String partition : partitions) {
            if (adoption.anyCommitted(partition, Plan.SNAPSHOT_SWEEP)) {
                committed.add(partition);
            }
        }
        return committed.isEmpty()
                ? Optional.empty()
                : Optional.of(
                        "partitions "
                                + committed
                                + " have committed snapshot units but no plan was handed out");
    }

    // ClickHouse's stops are the tasks' to raise; the check only retries
    private List<Part> readActiveParts() {
        try {
            return activeParts.get();
        } catch (SourceConnectorException e) {
            throw new ConnectException("the check couldn't read the active parts", e);
        }
    }

    private Optional<String> reason(String id, List<Plan> plans) {
        Plan any = plans.get(0);
        CommittedSweep committed = adoption.readForCheck(any.partition(), any.sweep());
        if (committed.isUnsettled()) {
            return Optional.empty();
        }
        if (committed.plans().isPresent()) {
            if (hashes(committed.plans().get()).equals(hashes(plans))) {
                settled.add(id);
                return Optional.empty();
            }
            return Optional.of(
                    "partition "
                            + any.partition()
                            + " sweep "
                            + any.sweep()
                            + " is committed under plans "
                            + hashes(committed.plans().get())
                            + ", not the "
                            + hashes(plans)
                            + " handed out");
        }
        IntervalSet closedSet = TaskAssignment.closedSetsOf(plans).get(any.partition());
        IntervalSet overlap = ClosedSet.overlap(closedSet, delivered.apply(any.partition()));
        if (overlap.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                "blocks "
                        + overlap
                        + " of partition "
                        + any.partition()
                        + " were delivered by their slots after they were planned into sweep "
                        + any.sweep());
    }

    // only the check's thread touches it
    private static final class Probe {
        int due;
        int gap = 1;

        void backOff(int check) {
            due = check + gap;
            gap = Math.min(2 * gap, MAX_PROBE_GAP_CHECKS);
        }
    }

    private static List<String> hashes(List<Plan> plans) {
        return plans.stream().map(p -> StoredPlan.of(p).hash()).collect(Collectors.toList());
    }

    private static String id(String partition, int sweep) {
        return partition + "/" + sweep;
    }
}
