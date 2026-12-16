package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The plans one {@code taskConfigs()} handed out, checked against the offsets while the tasks run
 * (hld-v4 §6 D2). A task whose plans are stale sends nothing and waits; this check finds why, so
 * the connector can plan again: a sweep committed under other plans is adopted, a closed set some
 * slot delivered into is planned again without those blocks. A sweep once seen committed as handed
 * out can't change any more (a committed plan is frozen) and isn't read again.
 */
final class PlanCheck {

    private final Map<String, List<Plan>> handedOut;
    private final PlanAdoption adoption;
    private final Function<String, List<SlotProgress>> delivered;
    private final Set<String> settled = ConcurrentHashMap.newKeySet();

    /**
     * @param plans every plan handed out, of every sweep
     * @param delivered every slot's committed progress in a partition; none without slots
     */
    PlanCheck(
            List<Plan> plans,
            PlanAdoption adoption,
            Function<String, List<SlotProgress>> delivered) {
        Map<String, List<Plan>> sweeps = new LinkedHashMap<>();
        for (Plan plan : plans) {
            sweeps.computeIfAbsent(id(plan.partition(), plan.sweep()), k -> new ArrayList<>())
                    .add(plan);
        }
        sweeps.replaceAll((id, sweep) -> List.copyOf(sweep));
        this.handedOut = Map.copyOf(sweeps);
        this.adoption = adoption;
        this.delivered = delivered;
    }

    /** The plans handed out for a partition's sweep, by plan index, if any. */
    Optional<List<Plan>> handedOut(String partition, int sweep) {
        return Optional.ofNullable(handedOut.get(id(partition, sweep)));
    }

    /**
     * Why the tasks need new configs, if they do. Reads only the offsets, never ClickHouse.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException if an offset is
     *     unreadable or a sweep has two committed plans; the tasks stop on it themselves
     */
    Optional<String> reconfigurationReason() {
        for (Map.Entry<String, List<Plan>> e : handedOut.entrySet()) {
            if (settled.contains(e.getKey())) {
                continue;
            }
            Optional<String> reason = reason(e.getKey(), e.getValue());
            if (reason.isPresent()) {
                return reason;
            }
        }
        return Optional.empty();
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
        IntervalSet overlap = ClosedSetCheck.overlap(closedSet, delivered.apply(any.partition()));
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

    private static List<String> hashes(List<Plan> plans) {
        return plans.stream().map(p -> StoredPlan.of(p).hash()).collect(Collectors.toList());
    }

    private static String id(String partition, int sweep) {
        return partition + "/" + sweep;
    }
}
