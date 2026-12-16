package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetStore;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetsView;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * After fencing, before anything is sent: no closed set a task knows may hold a block that a slot
 * has delivered, or a tile would send it again. A plan none of whose units is committed was made
 * while a slot delivered the block, and is stale; a plan already being delivered can't be helped.
 */
final class ClosedSetCheck {

    private ClosedSetCheck() {}

    /**
     * @param delivered every slot's committed progress, for each partition of {@code
     *     assignment.closedSets()}; a partition without slots has none
     * @return why the task's plans are stale, if a closed set overlaps a delivered set
     * @throws IdentityConflictException if a sweep with committed units overlaps one
     */
    static Optional<String> stale(
            TaskAssignment assignment,
            OffsetsView view,
            Map<String, List<SlotProgress>> delivered) {
        List<String> stale = new ArrayList<>();
        // every plan of a sweep has the sweep's closed set, and the task holds one of each sweep
        for (Plan plan : assignment.heldPlans()) {
            IntervalSet overlap =
                    overlap(plan.closedSet(), delivered.getOrDefault(plan.partition(), List.of()));
            if (overlap.isEmpty()) {
                continue;
            }
            String what =
                    "blocks "
                            + overlap
                            + " of partition "
                            + plan.partition()
                            + " sweep "
                            + plan.sweep()
                            + " plan "
                            + plan.index()
                            + " were delivered by their slots";
            if (view.anyDone(plan.partition(), plan.sweep())) {
                throw new IdentityConflictException(
                        what + ", and the sweep has committed tiles: they are sent twice");
            }
            stale.add(what);
        }
        // a closed set of another task's sweep: that task decides whether it's a stop
        assignment
                .closedSets()
                .forEach(
                        (partition, blocks) -> {
                            IntervalSet overlap =
                                    overlap(blocks, delivered.getOrDefault(partition, List.of()));
                            if (!overlap.isEmpty()) {
                                stale.add(
                                        "blocks "
                                                + overlap
                                                + " of partition "
                                                + partition
                                                + " are in a closed set and were delivered by"
                                                + " their slots");
                            }
                        });
        return stale.isEmpty() ? Optional.empty() : Optional.of(String.join("; ", stale));
    }

    /**
     * A slot must know every committed closed set of the partitions it reads, or it could claim a
     * tile's block. The connector hands out every committed sweep, so one the config lacks was
     * committed after the connector read the offsets.
     *
     * @return the active partitions without a closed set in the config whose snapshot sweep has
     *     committed units, if any
     */
    static Optional<String> unknownSweeps(
            OffsetStorageReader offsets,
            String table,
            TaskAssignment assignment,
            List<Part> activeParts) {
        Set<String> partitions = new TreeSet<>();
        for (Part part : activeParts) {
            partitions.add(part.partitionId());
        }
        partitions.removeAll(assignment.closedSets().keySet());
        List<String> missing = new ArrayList<>();
        for (String partition : partitions) {
            if (OffsetStore.anyCommitted(offsets, table, partition, Plan.SNAPSHOT_SWEEP)) {
                missing.add(partition);
            }
        }
        return missing.isEmpty()
                ? Optional.empty()
                : Optional.of("partitions " + missing + " have committed snapshot units");
    }

    /**
     * A slot, or a tile of a new plan, could send again the blocks of a catch-up round the
     * connector didn't know of when it planned: one committed by the previous generation after the
     * connector read the offsets.
     *
     * @return the rounds of active partitions the generation didn't hand out but that have
     *     committed units, if any
     */
    static Optional<String> unknownRounds(
            OffsetStorageReader offsets,
            String table,
            TaskAssignment assignment,
            List<Part> activeParts) {
        Map<String, List<Integer>> committed =
                OffsetStore.committedRounds(
                        offsets, table, roundsNotHandedOut(assignment.rounds(), activeParts));
        return committed.isEmpty()
                ? Optional.empty()
                : Optional.of("catch-up rounds " + committed + " have committed units");
    }

    /** Rounds 1 to 63 of every active partition, but those handed out, by partition. */
    static Map<String, List<Integer>> roundsNotHandedOut(
            Map<String, List<Integer>> handedOut, List<Part> activeParts) {
        Map<String, List<Integer>> rounds = new TreeMap<>();
        for (Part part : activeParts) {
            rounds.computeIfAbsent(
                    part.partitionId(),
                    p -> {
                        List<Integer> sweeps = new ArrayList<>();
                        for (int sweep = 1; sweep <= Plan.LAST_ROUND; sweep++) {
                            if (!handedOut.getOrDefault(p, List.of()).contains(sweep)) {
                                sweeps.add(sweep);
                            }
                        }
                        return sweeps;
                    });
        }
        return rounds;
    }

    /** The blocks of {@code closedSet} that any of the slots delivered. */
    static IntervalSet overlap(IntervalSet closedSet, List<SlotProgress> slots) {
        IntervalSet overlap = IntervalSet.empty();
        for (SlotProgress slot : slots) {
            overlap = overlap.union(slot.deliveredWithin(closedSet));
        }
        return overlap;
    }
}
