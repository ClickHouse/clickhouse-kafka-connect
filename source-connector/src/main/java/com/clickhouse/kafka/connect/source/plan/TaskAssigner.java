package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Hands the units of the plans to tasks in runs, in plan order, each run about an even share of the
 * estimated rows (hld-v4 §8.3), so a task holds only a few plans and its config stays small. Only
 * the balance depends on it; any assignment is correct.
 *
 * <p>A sweep of several plans is carried whole by one task, the one with most of its rows: that
 * task holds all its plans and commits them with its first unit of the sweep, which it reads first.
 * The other tasks of the sweep hold their own plans and the hashes of the rest.
 */
public final class TaskAssigner {

    private TaskAssigner() {}

    /**
     * With {@code slots}, the new blocks too: slot {@code s} goes to task {@code s mod tasks}, so
     * up to 16 tasks get slots and any beyond read tiles only (hld-v4 §8.3). At least one task, and
     * never more tile tasks than there are units.
     *
     * @param planHash the hash each plan is stored under
     */
    public static List<TaskAssignment> assign(
            List<Plan> plans, int maxTasks, boolean slots, Function<Plan, String> planHash) {
        List<UnitRef> units = new ArrayList<>();
        for (Plan plan : plans) {
            for (int i = 0; i < plan.units().size(); i++) {
                units.add(new UnitRef(plan, i));
            }
        }
        int forTiles = Math.min(maxTasks, units.size());
        int forSlots = slots ? Math.min(maxTasks, Slots.COUNT) : 1;
        int tasks = Math.max(1, Math.max(forTiles, forSlots));
        List<List<UnitRef>> assigned = runs(units, tasks);
        Map<String, Integer> carriers = carriers(plans, assigned);
        Map<String, SweepHashes> sweeps = sweepHashes(plans, planHash);
        // a slot must know every closed set, or it could claim a tile's block
        Map<String, IntervalSet> closedSets = slots ? TaskAssignment.closedSetsOf(plans) : Map.of();
        Map<String, List<Integer>> rounds = TaskAssignment.roundsOf(plans);
        List<TaskAssignment> result = new ArrayList<>();
        for (int t = 0; t < tasks; t++) {
            List<Integer> owned = new ArrayList<>();
            for (int slot = 0; slots && slot < Slots.COUNT; slot++) {
                if (Slots.taskOf(slot, tasks) == t) {
                    owned.add(slot);
                }
            }
            List<Plan> held = held(plans, assigned.get(t), carriers, t);
            List<SweepHashes> touched = new ArrayList<>();
            for (Plan plan : held) {
                SweepHashes sweep = sweeps.get(id(plan));
                if (!touched.contains(sweep)) {
                    touched.add(sweep);
                }
            }
            result.add(
                    new TaskAssignment(
                            t,
                            readingOrder(assigned.get(t), carriers, t),
                            held,
                            touched,
                            owned,
                            closedSets,
                            rounds));
        }
        return result;
    }

    // Each task takes the next units until it nears an even share of the rows left; a unit goes
    // to the next task when that leaves the current one closer to its share. Every task gets a
    // unit while there are units for each.
    private static List<List<UnitRef>> runs(List<UnitRef> units, int tasks) {
        List<List<UnitRef>> assigned = new ArrayList<>();
        for (int t = 0; t < tasks; t++) {
            assigned.add(new ArrayList<>());
        }
        long left = units.stream().mapToLong(UnitRef::estimatedRows).sum();
        double share = (double) left / tasks;
        long load = 0;
        int t = 0;
        for (int i = 0; i < units.size(); i++) {
            UnitRef unit = units.get(i);
            boolean empty = assigned.get(t).isEmpty();
            boolean nearShare = load + unit.estimatedRows() / 2.0 > share;
            boolean othersNeedUnits = units.size() - i <= tasks - 1 - t;
            if (t < tasks - 1 && !empty && (nearShare || othersNeedUnits)) {
                t++;
                share = (double) left / (tasks - t);
                load = 0;
            }
            assigned.get(t).add(unit);
            load += unit.estimatedRows();
            left -= unit.estimatedRows();
        }
        return assigned;
    }

    // the task with most of the estimated rows of each sweep of several plans, the first on a tie
    private static Map<String, Integer> carriers(List<Plan> plans, List<List<UnitRef>> assigned) {
        Map<String, Integer> planCount = new HashMap<>();
        for (Plan plan : plans) {
            planCount.merge(id(plan), 1, Integer::sum);
        }
        Map<String, long[]> rows = new HashMap<>();
        for (int t = 0; t < assigned.size(); t++) {
            for (UnitRef unit : assigned.get(t)) {
                if (planCount.get(id(unit.plan())) > 1) {
                    rows.computeIfAbsent(id(unit.plan()), k -> new long[assigned.size()])[t] +=
                            unit.estimatedRows() + 1;
                }
            }
        }
        Map<String, Integer> carriers = new HashMap<>();
        rows.forEach(
                (sweep, byTask) -> {
                    int most = 0;
                    for (int t = 1; t < byTask.length; t++) {
                        if (byTask[t] > byTask[most]) {
                            most = t;
                        }
                    }
                    carriers.put(sweep, most);
                });
        return carriers;
    }

    private static Map<String, SweepHashes> sweepHashes(
            List<Plan> plans, Function<Plan, String> planHash) {
        Map<String, List<Plan>> bySweep = new LinkedHashMap<>();
        for (Plan plan : plans) {
            bySweep.computeIfAbsent(id(plan), k -> new ArrayList<>()).add(plan);
        }
        Map<String, SweepHashes> sweeps = new HashMap<>();
        bySweep.forEach(
                (id, sweep) -> {
                    sweep.sort(Comparator.comparingInt(Plan::index));
                    List<String> hashes = new ArrayList<>();
                    for (int i = 0; i < sweep.size(); i++) {
                        if (sweep.get(i).index() != i) {
                            throw new IllegalArgumentException(
                                    "plans " + sweep + " aren't numbered from 0");
                        }
                        hashes.add(planHash.apply(sweep.get(i)));
                    }
                    Plan any = sweep.get(0);
                    sweeps.put(id, new SweepHashes(any.partition(), any.sweep(), hashes));
                });
        return sweeps;
    }

    // its units' plans, and every plan of each sweep it carries, in plan order
    private static List<Plan> held(
            List<Plan> plans, List<UnitRef> units, Map<String, Integer> carriers, int task) {
        List<Plan> held = new ArrayList<>();
        for (Plan plan : plans) {
            boolean carried = Integer.valueOf(task).equals(carriers.get(id(plan)));
            if (carried || units.stream().anyMatch(u -> u.plan().equals(plan))) {
                held.add(plan);
            }
        }
        return held;
    }

    // largest first; a carrier reads its largest unit of each sweep it carries before anything
    // else, as the other tasks of that sweep wait for it
    private static List<UnitRef> readingOrder(
            List<UnitRef> units, Map<String, Integer> carriers, int task) {
        List<UnitRef> bySize = new ArrayList<>(units);
        // stable: equal units keep plan order
        bySize.sort(Comparator.comparingLong(UnitRef::estimatedRows).reversed());
        List<UnitRef> carriersFirst = new ArrayList<>();
        for (UnitRef unit : bySize) {
            boolean carried = Integer.valueOf(task).equals(carriers.get(id(unit.plan())));
            boolean firstOfItsSweep =
                    carriersFirst.stream().noneMatch(u -> id(u.plan()).equals(id(unit.plan())));
            if (carried && firstOfItsSweep) {
                carriersFirst.add(unit);
            }
        }
        List<UnitRef> order = new ArrayList<>(carriersFirst);
        bySize.stream().filter(u -> !carriersFirst.contains(u)).forEach(order::add);
        return order;
    }

    private static String id(Plan plan) {
        return plan.partition() + "/" + plan.sweep();
    }
}
