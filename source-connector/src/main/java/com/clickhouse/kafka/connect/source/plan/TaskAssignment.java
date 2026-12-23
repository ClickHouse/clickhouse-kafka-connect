package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * One task's work: its units, the plans it holds whole, and the hashes of every plan of the sweeps
 * its units touch, which the task checks against the committed offsets as a whole. It holds the
 * plans of its own units, and every plan of a sweep it carries (see {@link #carriedSweep}).
 */
public final class TaskAssignment {

    private final int taskId;
    private final List<UnitRef> units;
    private final List<Plan> plans;
    private final List<Plan> heldPlans;
    private final List<SweepHashes> sweeps;
    private final List<Integer> slots;
    private final Map<String, IntervalSet> closedSets;
    private final Map<String, List<Integer>> rounds;

    /**
     * @param heldPlans the plans this task holds whole: those of its units, and every plan of each
     *     sweep it carries
     * @param sweeps every sweep its held plans belong to, with all their plan hashes
     * @param slots the slots whose new blocks this task reads, in every partition; they don't claim
     *     the blocks of {@code closedSets}
     * @param closedSets the blocks every plan of each partition holds, which the slots never claim
     * @param rounds the catch-up rounds of each partition handed out to any task of the generation
     * @throws IllegalArgumentException if a unit's plan isn't held, or a held plan's sweep or hash
     *     is missing from {@code sweeps}
     */
    public TaskAssignment(
            int taskId,
            List<UnitRef> units,
            List<Plan> heldPlans,
            List<SweepHashes> sweeps,
            List<Integer> slots,
            Map<String, IntervalSet> closedSets,
            Map<String, List<Integer>> rounds) {
        this.taskId = taskId;
        this.units = List.copyOf(units);
        this.heldPlans = List.copyOf(heldPlans);
        this.sweeps = List.copyOf(sweeps);
        this.slots = List.copyOf(slots);
        this.closedSets = Map.copyOf(closedSets);
        Map<String, List<Integer>> sorted = new TreeMap<>();
        rounds.forEach(
                (p, numbers) ->
                        sorted.put(
                                p,
                                numbers.stream()
                                        .sorted()
                                        .distinct()
                                        .collect(Collectors.toUnmodifiableList())));
        this.rounds = Collections.unmodifiableMap(sorted);
        List<Plan> plans = new ArrayList<>();
        for (UnitRef unit : units) {
            if (!heldPlans.contains(unit.plan())) {
                throw new IllegalArgumentException(unit + " of a plan the task doesn't hold");
            }
            if (!plans.contains(unit.plan())) {
                plans.add(unit.plan());
            }
        }
        for (Plan plan : heldPlans) {
            if (plan.index() >= sweepOf(plan).hashes().size()) {
                throw new IllegalArgumentException(plan + " isn't in its sweep's hashes");
            }
        }
        this.plans = List.copyOf(plans);
    }

    public int taskId() {
        return taskId;
    }

    /** Its units, in the order it reads them. */
    public List<UnitRef> units() {
        return units;
    }

    public List<Integer> slots() {
        return slots;
    }

    /** The union of every plan's closed set, by partition: the blocks that belong to the tiles. */
    public Map<String, IntervalSet> closedSets() {
        return closedSets;
    }

    /**
     * The catch-up rounds handed out to the generation, by partition, in sweep order: a committed
     * round of an active partition not among them is one the connector didn't know of.
     */
    public Map<String, List<Integer>> rounds() {
        return rounds;
    }

    /** The catch-up rounds among the plans, by partition. */
    public static Map<String, List<Integer>> roundsOf(List<Plan> plans) {
        Map<String, List<Integer>> rounds = new TreeMap<>();
        for (Plan plan : plans) {
            if (Plan.isRound(plan.sweep())) {
                List<Integer> sweeps =
                        rounds.computeIfAbsent(plan.partition(), p -> new ArrayList<>());
                if (!sweeps.contains(plan.sweep())) {
                    sweeps.add(plan.sweep());
                }
            }
        }
        return rounds;
    }

    /** The union of the plans' closed sets, by partition. */
    public static Map<String, IntervalSet> closedSetsOf(List<Plan> plans) {
        Map<String, IntervalSet> closed = new TreeMap<>();
        for (Plan plan : plans) {
            closed.merge(plan.partition(), plan.closedSet(), IntervalSet::union);
        }
        return closed;
    }

    /** The plans it holds whole: those of its units, and every plan of each sweep it carries. */
    public List<Plan> heldPlans() {
        return heldPlans;
    }

    /** Every sweep its units touch, with the hashes of all their plans. */
    public List<SweepHashes> sweeps() {
        return sweeps;
    }

    /**
     * The hashes of every plan of {@code plan}'s sweep.
     *
     * @throws IllegalArgumentException if the plan's sweep isn't one of this task's
     */
    public SweepHashes sweepOf(Plan plan) {
        for (SweepHashes sweep : sweeps) {
            if (sweep.partition().equals(plan.partition()) && sweep.sweep() == plan.sweep()) {
                return sweep;
            }
        }
        throw new IllegalArgumentException(plan + " isn't of a sweep of " + this);
    }

    /**
     * Every plan of {@code plan}'s sweep, by plan index, when the sweep is named by a sweep entry
     * and this task holds all its plans: then this task commits them, and the entry, with its first
     * unit of the sweep.
     */
    public Optional<List<Plan>> carriedSweep(Plan plan) {
        SweepHashes sweep = sweepOf(plan);
        List<Plan> held = new ArrayList<>();
        for (Plan other : heldPlans) {
            if (other.partition().equals(plan.partition()) && other.sweep() == plan.sweep()) {
                held.add(other);
            }
        }
        held.sort(Comparator.comparingInt(Plan::index));
        if (!sweep.namedByEntry() || held.size() != sweep.hashes().size()) {
            return Optional.empty();
        }
        return Optional.of(held);
    }

    /** The plans of its units, in the order the units first name them. */
    public List<Plan> plans() {
        return plans;
    }

    @Override
    public String toString() {
        return "task " + taskId + " " + units;
    }
}
